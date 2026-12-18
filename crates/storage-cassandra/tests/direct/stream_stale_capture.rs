// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A write whose capture came from key info cached before a disable and an
//! enable is read back with the view type and images of the stream it landed
//! in, when the capture holds every image that stream names. A capture that
//! lacks one keeps its own view type, so a record never names an image it
//! lacks.

use std::sync::Arc;

use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, KeySchemaElement, KeyType,
    ScalarAttributeType, StreamSpecification, StreamViewType,
};
use extenddb_storage::{DataEngine, StreamCapture, StreamEngine, TableEngine};

use super::stream_disable::{activate, describe_stream, describe_table, set_stream};
use crate::helpers::setup_engine;

type Seen = (StreamViewType, Option<String>, Option<String>);

/// Write two versions of one item with a capture of `capture_view` into a
/// table whose current stream has `stream_view`, and read the records back.
async fn read_back(capture_view: StreamViewType, stream_view: StreamViewType) -> Vec<Seen> {
    let engine = setup_engine().await;
    let account = crate::helpers::unique_test_account();
    crate::helpers::ensure_test_account(&engine, &account)
        .await
        .unwrap();
    let name = "StreamStale";
    engine
        .create_table(
            &account,
            CreateTableInput {
                table_name: name.to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "id".to_owned(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "id".to_owned(),
                    attribute_type: ScalarAttributeType::S,
                }],
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(capture_view),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    activate(&engine).await;
    let key_info = engine.table_key_info(&account, name).await.unwrap();
    let view_name = serde_json::to_value(stream_view).unwrap();
    for spec in [
        serde_json::json!({"StreamEnabled": false}),
        serde_json::json!({"StreamEnabled": true, "StreamViewType": view_name}),
    ] {
        set_stream(&engine, &account, name, spec).await.unwrap();
    }
    let capture = StreamCapture {
        view_type: capture_view,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    for v in ["1", "2"] {
        let item = [
            ("id".to_owned(), AttributeValue::S("k".to_owned())),
            ("v".to_owned(), AttributeValue::S(v.to_owned())),
        ]
        .into_iter()
        .collect();
        engine
            .put_item(
                &key_info,
                item,
                false,
                None,
                &Default::default(),
                Some(&capture),
            )
            .await
            .unwrap();
    }
    let arn = describe_table(&engine, &account, name)
        .await
        .latest_stream_arn
        .unwrap();
    let v = |i: &Option<extenddb_core::types::Item>| {
        i.as_ref().and_then(|i| match i.get("v") {
            Some(AttributeValue::S(s)) => Some(s.clone()),
            _ => None,
        })
    };
    let mut seen = Vec::new();
    for shard in describe_stream(&engine, &account, &arn).await.shards {
        let (records, _) = engine
            .get_stream_records(&account, &arn, &shard.shard_id, None, 1000)
            .await
            .unwrap();
        for r in records {
            let d = r.dynamodb;
            seen.push((
                d.sequence_number.clone(),
                (d.stream_view_type, v(&d.new_image), v(&d.old_image)),
            ));
        }
    }
    seen.sort_by(|a, b| a.0.cmp(&b.0));
    seen.into_iter().map(|(_, r)| r).collect()
}

fn s(x: &str) -> Option<String> {
    Some(x.to_owned())
}

#[tokio::test]
async fn a_stale_wider_capture_is_read_with_the_view_type_of_its_stream() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use StreamViewType::{KeysOnly, NewAndOldImages, NewImage, OldImage};
    assert_eq!(
        read_back(NewAndOldImages, KeysOnly).await,
        [(KeysOnly, None, None), (KeysOnly, None, None)]
    );
    assert_eq!(
        read_back(NewAndOldImages, NewImage).await,
        [(NewImage, s("1"), None), (NewImage, s("2"), None)]
    );
    assert_eq!(
        read_back(NewAndOldImages, OldImage).await,
        [(OldImage, None, None), (OldImage, None, s("1"))]
    );
}

#[tokio::test]
async fn a_stale_narrower_capture_keeps_its_own_view_type() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use StreamViewType::{KeysOnly, NewAndOldImages, NewImage, OldImage};
    assert_eq!(
        read_back(KeysOnly, NewAndOldImages).await,
        [(KeysOnly, None, None), (KeysOnly, None, None)]
    );
    assert_eq!(
        read_back(NewImage, OldImage).await,
        [(NewImage, s("1"), None), (NewImage, s("2"), None)]
    );
    assert_eq!(
        read_back(OldImage, NewImage).await,
        [(OldImage, None, None), (OldImage, None, s("1"))]
    );
}
