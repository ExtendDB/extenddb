// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests for the stream lifecycle: a disable closes the stream,
//! an enable creates a new one, and of two overlapping stream changes exactly
//! one is applied.
//!
//! They need a replica set and read its URI from `EXTENDDB_TEST_MONGODB_URI`
//! (for example `mongodb://127.0.0.1:27482/?directConnection=true`). They are
//! `#[ignore]`d so `cargo test --lib` passes without one; run them with
//! `cargo test -p extenddb-storage-mongodb --lib -- --ignored live_stream`.
//! Each test uses its own catalog and data databases and drops them.

use std::sync::Arc;

use mongodb::bson::{Document, doc};

use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, DescribeStreamInput,
    DescribeTableInput, Item, KeySchemaElement, KeyType, ScalarAttributeType, StreamSpecification,
    StreamStatus, StreamViewType, TableDescription,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, StreamCapture, StreamEngine, TableEngine};

use crate::MongoEngine;

const ACCOUNT: &str = "123456789012";

fn uri() -> String {
    std::env::var("EXTENDDB_TEST_MONGODB_URI").expect(
        "set EXTENDDB_TEST_MONGODB_URI to a MongoDB replica set, e.g. \
         mongodb://127.0.0.1:27482/?directConnection=true",
    )
}

async fn engine() -> MongoEngine {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let client = mongodb::Client::with_uri_str(uri()).await.expect("client");
    let engine = MongoEngine::for_test(
        &client,
        client.database(&format!("s{}_cat", &tag[..12])),
        client.database(&format!("s{}_data", &tag[..12])),
    );
    engine
        .catalog_db
        .collection::<Document>("settings")
        .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
        .await
        .expect("settings");
    engine
}

async fn finish(engine: MongoEngine) {
    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

async fn stream_table(engine: &MongoEngine, name: &str) -> TableDescription {
    engine
        .create_table_impl(
            ACCOUNT,
            CreateTableInput {
                table_name: name.to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_owned(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::KeysOnly),
                }),
                ..Default::default()
            },
            false,
        )
        .await
        .expect("create")
}

fn set_stream(name: &str, spec: serde_json::Value) -> extenddb_core::types::UpdateTableInput {
    serde_json::from_value(serde_json::json!({"TableName": name, "StreamSpecification": spec}))
        .expect("input")
}

async fn describe_stream(
    engine: &MongoEngine,
    arn: &str,
) -> extenddb_core::types::StreamDescription {
    engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn.to_owned(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect("describe stream")
}

/// Of two stream changes fired at the same instant, one is applied and the
/// other refused; the table ends with one stream enabled and four open
/// shards, and every other shard closed.
async fn overlapping_pair(
    engine: &MongoEngine,
    name: &str,
    a: serde_json::Value,
    b: serde_json::Value,
) -> (usize, usize) {
    let (ra, rb) = tokio::join!(
        engine.update_table(ACCOUNT, set_stream(name, a)),
        engine.update_table(ACCOUNT, set_stream(name, b)),
    );
    let ok = [&ra, &rb].iter().filter(|r| r.is_ok()).count();
    let refused = [&ra, &rb]
        .iter()
        .filter(|r| {
            matches!(
                r,
                Err(StorageError::Validation(_)) | Err(StorageError::TableNotActive(_))
            )
        })
        .count();
    for r in [&ra, &rb] {
        if let Err(e) = r {
            assert!(
                matches!(
                    e,
                    StorageError::Validation(_) | StorageError::TableNotActive(_)
                ),
                "{e:?}"
            );
        }
    }
    (ok, refused)
}

async fn audit(engine: &MongoEngine, name: &str) {
    let table = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("describe table");
    let (listed, _) = engine
        .list_streams(ACCOUNT, Some(name), 100, None)
        .await
        .expect("list");
    let mut enabled = 0;
    for s in &listed {
        let d = describe_stream(engine, &s.stream_arn).await;
        let open = d
            .shards
            .iter()
            .filter(|x| x.sequence_number_range.ending_sequence_number.is_none())
            .count();
        match d.stream_status {
            StreamStatus::Enabled => {
                enabled += 1;
                assert_eq!(d.shards.len(), 4, "{}", s.stream_arn);
                assert_eq!(open, 4, "an enabled stream has every shard open");
                assert_eq!(
                    table.latest_stream_arn.as_deref(),
                    Some(s.stream_arn.as_str())
                );
            }
            _ => assert_eq!(open, 0, "a disabled stream has every shard closed"),
        }
    }
    let spec_enabled = table
        .stream_specification
        .as_ref()
        .is_some_and(|s| s.stream_enabled);
    assert_eq!(enabled, usize::from(spec_enabled));
}

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_overlapping_changes_apply_exactly_one() {
    let engine = engine().await;
    let name = "overlap";
    stream_table(&engine, name).await;
    let disable = serde_json::json!({"StreamEnabled": false});
    let enable = serde_json::json!({"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"});
    let mut applied = 0;
    let mut refused = 0;
    for round in 0..10 {
        // Alternate the pairs so both orders and both mixes are exercised.
        let (a, b) = match round % 3 {
            0 => (disable.clone(), disable.clone()),
            1 => (enable.clone(), disable.clone()),
            _ => (disable.clone(), enable.clone()),
        };
        let (ok, no) = overlapping_pair(&engine, name, a, b).await;
        assert_eq!(
            (ok, no),
            (1, 1),
            "round {round}: exactly one change applies"
        );
        applied += ok;
        refused += no;
        audit(&engine, name).await;
        // Bring the table back to enabled for the next round.
        let _ = engine
            .update_table(ACCOUNT, set_stream(name, enable.clone()))
            .await;
        audit(&engine, name).await;
    }
    assert_eq!((applied, refused), (10, 10));
    finish(engine).await;
}

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_disable_closes_and_enable_replaces() {
    let engine = engine().await;
    let desc = stream_table(&engine, "lifecycle").await;
    let old = desc.latest_stream_arn.expect("arn");
    engine
        .update_table(
            ACCOUNT,
            set_stream("lifecycle", serde_json::json!({"StreamEnabled": false})),
        )
        .await
        .expect("disable");
    let closed = describe_stream(&engine, &old).await;
    assert!(matches!(closed.stream_status, StreamStatus::Disabled));
    assert_eq!(closed.stream_view_type, StreamViewType::KeysOnly);
    assert!(
        closed
            .shards
            .iter()
            .all(|x| x.sequence_number_range.ending_sequence_number.is_some())
    );
    let re = engine
        .update_table(
            ACCOUNT,
            set_stream(
                "lifecycle",
                serde_json::json!({"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}),
            ),
        )
        .await
        .expect("enable");
    let new = re.latest_stream_arn.expect("new arn");
    assert_ne!(new, old);
    let d = describe_stream(&engine, &new).await;
    assert!(matches!(d.stream_status, StreamStatus::Enabled));
    assert_eq!(d.stream_view_type, StreamViewType::NewImage);
    audit(&engine, "lifecycle").await;
    finish(engine).await;
}

/// The `StreamViewType` and the `v` of the new and old image of every record
/// of one key, oldest first (sequence numbers only order within a shard). `None` is a missing image.
async fn record_views(
    engine: &MongoEngine,
    pk: &str,
) -> Vec<(String, Option<String>, Option<String>)> {
    use futures::TryStreamExt;
    let docs: Vec<Document> = engine
        .data_db
        .collection::<Document>("stream_records")
        .find(doc! { "record_data.dynamodb.Keys.pk.S": pk })
        .sort(doc! { "sequence_number": 1 })
        .await
        .expect("read records")
        .try_collect()
        .await
        .expect("collect records");
    docs.iter()
        .map(|d| {
            let r = d
                .get_document("record_data")
                .and_then(|r| r.get_document("dynamodb"))
                .expect("record_data.dynamodb");
            let image_v = |k: &str| {
                r.get_document(k)
                    .ok()
                    .and_then(|i| i.get_document("v").ok())
                    .and_then(|v| v.get_str("S").ok())
                    .map(str::to_owned)
            };
            (
                r.get_str("StreamViewType").expect("view type").to_owned(),
                image_v("NewImage"),
                image_v("OldImage"),
            )
        })
        .collect()
}

/// A write whose capture came from key info cached before a disable and an
/// enable records with the new stream's view type and the right image of each
/// side, for every pair of earlier and new view types.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_a_stale_capture_records_with_the_view_type_of_the_stream_it_lands_in() {
    use StreamViewType::{KeysOnly, NewAndOldImages, NewImage, OldImage};
    let engine = engine().await;
    stream_table(&engine, "stale").await;
    let name = |v: StreamViewType| {
        serde_json::to_value(v)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    };
    let owned = |x: Option<&str>| x.map(str::to_owned);
    let maps = extenddb_core::expression::ExpressionMaps::default();
    let mut earlier = NewAndOldImages;
    for (n, view) in [KeysOnly, NewAndOldImages, NewImage, OldImage, KeysOnly]
        .into_iter()
        .enumerate()
    {
        for spec in [
            serde_json::json!({"StreamEnabled": false}),
            serde_json::json!({"StreamEnabled": true, "StreamViewType": name(view)}),
        ] {
            engine
                .update_table(ACCOUNT, set_stream("stale", spec))
                .await
                .expect("change the stream");
        }
        let key_info = engine
            .table_key_info(ACCOUNT, "stale")
            .await
            .expect("key info");
        let capture = StreamCapture {
            view_type: earlier,
            user_identity: None,
            region: Arc::from("us-east-1"),
        };
        let pk = format!("k{n}");
        for v in ["1", "2"] {
            let item: Item = [
                ("pk".to_owned(), AttributeValue::S(pk.clone())),
                ("v".to_owned(), AttributeValue::S(v.to_owned())),
            ]
            .into_iter()
            .collect();
            engine
                .put_item(&key_info, item, false, None, &maps, Some(&capture))
                .await
                .expect("put");
        }
        let new_image = matches!(view, NewImage | NewAndOldImages);
        let old_image = matches!(view, OldImage | NewAndOldImages);
        assert_eq!(
            record_views(&engine, &pk).await,
            [
                (name(view), owned(new_image.then_some("1")), None),
                (
                    name(view),
                    owned(new_image.then_some("2")),
                    owned(old_image.then_some("1"))
                ),
            ],
            "stale capture {earlier:?} on a {view:?} stream"
        );
        earlier = view;
    }
    finish(engine).await;
}

/// A write whose key info was cached before the table was deleted and created
/// again lands in the new table's stream, and records with that stream's view
/// type and images, not the cached capture's.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_a_write_through_key_info_of_a_deleted_table_takes_the_new_stream() {
    let engine = engine().await;
    stream_table(&engine, "again").await;
    let key_info = engine
        .table_key_info(ACCOUNT, "again")
        .await
        .expect("key info");
    engine
        .delete_table(
            ACCOUNT,
            extenddb_core::types::DeleteTableInput {
                table_name: "again".to_owned(),
            },
        )
        .await
        .expect("delete");
    stream_table(&engine, "again").await;
    let capture = StreamCapture {
        view_type: StreamViewType::NewAndOldImages,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    let item: Item = [
        ("pk".to_owned(), AttributeValue::S("k".to_owned())),
        ("v".to_owned(), AttributeValue::S("1".to_owned())),
    ]
    .into_iter()
    .collect();
    let maps = extenddb_core::expression::ExpressionMaps::default();
    engine
        .put_item(&key_info, item, false, None, &maps, Some(&capture))
        .await
        .expect("put");
    assert_eq!(
        record_views(&engine, "k").await,
        [("KEYS_ONLY".to_owned(), None, None)]
    );
    finish(engine).await;
}
