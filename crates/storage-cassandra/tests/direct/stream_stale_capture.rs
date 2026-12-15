// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A write whose capture came from key info cached before a disable and an
//! enable is read back with the view type and images of the stream it landed
//! in, when the capture is the wider one.

use std::sync::Arc;

use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, KeySchemaElement, KeyType,
    ScalarAttributeType, StreamSpecification, StreamViewType,
};
use extenddb_storage::{DataEngine, StreamCapture, StreamEngine, TableEngine};

use super::stream_disable::{activate, describe_stream, describe_table, set_stream};
use crate::helpers::setup_engine;

#[tokio::test]
async fn a_stale_wider_capture_is_read_with_the_view_type_of_its_stream() {
    use StreamViewType::{KeysOnly, NewAndOldImages, NewImage, OldImage};
    if crate::helpers::skip_without_cassandra() {
        return;
    }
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
                    stream_view_type: Some(NewAndOldImages),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    activate(&engine).await;
    let owned = |x: Option<&str>| x.map(str::to_owned);
    let name_of = |v: StreamViewType| {
        serde_json::to_value(v)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    };
    for (n, view) in [KeysOnly, NewImage, OldImage, NewAndOldImages]
        .into_iter()
        .enumerate()
    {
        for spec in [
            serde_json::json!({"StreamEnabled": false}),
            serde_json::json!({"StreamEnabled": true, "StreamViewType": name_of(view)}),
        ] {
            set_stream(&engine, &account, name, spec).await.unwrap();
        }
        let key_info = engine.table_key_info(&account, name).await.unwrap();
        let capture = StreamCapture {
            view_type: NewAndOldImages,
            user_identity: None,
            region: Arc::from("us-east-1"),
        };
        let pk = format!("k{n}");
        for v in ["1", "2"] {
            let item = [
                ("id".to_owned(), AttributeValue::S(pk.clone())),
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
        let mut seen = Vec::new();
        for shard in describe_stream(&engine, &account, &arn).await.shards {
            let (records, _) = engine
                .get_stream_records(&account, &arn, &shard.shard_id, None, 1000)
                .await
                .unwrap();
            for r in records {
                let d = r.dynamodb;
                let v = |i: &Option<extenddb_core::types::Item>| {
                    i.as_ref().and_then(|i| match i.get("v") {
                        Some(AttributeValue::S(s)) => Some(s.clone()),
                        _ => None,
                    })
                };
                seen.push((
                    d.sequence_number.clone(),
                    d.stream_view_type,
                    v(&d.new_image),
                    v(&d.old_image),
                ));
            }
        }
        seen.sort_by(|a, b| a.0.cmp(&b.0));
        let new_image = matches!(view, NewImage | NewAndOldImages);
        let old_image = matches!(view, OldImage | NewAndOldImages);
        let got: Vec<_> = seen.into_iter().map(|(_, t, n, o)| (t, n, o)).collect();
        assert_eq!(
            got,
            [
                (view, owned(new_image.then_some("1")), None),
                (
                    view,
                    owned(new_image.then_some("2")),
                    owned(old_image.then_some("1"))
                ),
            ],
            "stale capture NewAndOldImages on a {view:?} stream"
        );
    }
}
