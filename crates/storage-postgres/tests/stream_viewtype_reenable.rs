// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A write whose capture came from key info cached before a disable and an
//! enable records with the view type of the stream it lands in.
//!
//! Needs `EXTENDDB_TEST_PG_CONNECTION_STRING` (host-only, e.g.
//! `postgres://user:pass@127.0.0.1:5432`); skips otherwise. Each test builds
//! its own scratch database and drops it afterwards.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use fixture::*;

/// The `StreamViewType` and the `v` of the new and old image of every record,
/// oldest first. `None` is a missing image.
type Views = Vec<(String, Option<String>, Option<String>)>;

async fn record_views(s: &Scratch) -> Views {
    number_pending(s).await;
    let rows: Vec<String> =
        sqlx::query_scalar("SELECT record_data::text FROM stream_records ORDER BY sequence_number")
            .fetch_all(&s.data)
            .await
            .expect("read records");
    rows.iter()
        .map(|r| {
            let v: serde_json::Value = serde_json::from_str(r).expect("record json");
            let d = &v["dynamodb"];
            let image_v = |k: &str| {
                d.get(k)
                    .and_then(|i| i["v"]["S"].as_str())
                    .map(str::to_owned)
            };
            (
                d["StreamViewType"].as_str().expect("view type").to_owned(),
                image_v("NewImage"),
                image_v("OldImage"),
            )
        })
        .collect()
}

async fn put_v(s: &Scratch, pk: &str, v: &str, view_type: StreamViewType) {
    let key_info = s
        .engine
        .table_key_info(ACCOUNT, "t698")
        .await
        .expect("key info");
    let item =
        serde_json::from_value(serde_json::json!({"pk": {"S": pk}, "v": {"S": v}})).expect("item");
    let capture = StreamCapture {
        view_type,
        user_identity: None,
        region: REGION.into(),
    };
    s.engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &ExpressionMaps::default(),
            Some(&capture),
        )
        .await
        .expect("put");
}

#[tokio::test]
async fn a_stale_capture_records_with_the_view_type_of_the_stream_it_lands_in() {
    use StreamViewType::{KeysOnly, NewAndOldImages, NewImage, OldImage};
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    s.engine
        .create_table(ACCOUNT, table_input("t698", true))
        .await
        .expect("create");
    activate(&s, "t698").await;
    let owned = |x: Option<&str>| x.map(str::to_owned);
    let name = |v: StreamViewType| {
        serde_json::to_value(v)
            .unwrap()
            .as_str()
            .unwrap()
            .to_owned()
    };
    let mut earlier = NewAndOldImages;
    for (n, view) in [KeysOnly, NewAndOldImages, NewImage, OldImage, KeysOnly]
        .into_iter()
        .enumerate()
    {
        set_stream(&s, "t698", serde_json::json!({"StreamEnabled": false}))
            .await
            .expect("disable");
        set_stream(
            &s,
            "t698",
            serde_json::json!({"StreamEnabled": true, "StreamViewType": name(view)}),
        )
        .await
        .expect("enable");
        let before = record_views(&s).await.len();
        let pk = format!("k{n}");
        put_v(&s, &pk, "1", earlier).await;
        put_v(&s, &pk, "2", earlier).await;
        let views = record_views(&s).await;
        let new_image = matches!(view, NewImage | NewAndOldImages);
        let old_image = matches!(view, OldImage | NewAndOldImages);
        assert_eq!(
            views[before..],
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
    s.cleanup().await;
}
