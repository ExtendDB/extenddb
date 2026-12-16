// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL sweep's windows of the index on a live MongoDB replica set: the
//! resume key, the wrap, the head window, and the end of a cycle at the
//! window ends it recorded when it started.

use std::collections::BTreeSet;

use extenddb_core::types::{AttributeValue, DeleteTableInput, TableKeyInfo};
use extenddb_storage::{MetadataEngine, TableEngine};
use mongodb::bson::{Document, doc};

use super::super::ttl_query::{SweepWindows, find_expired, resume_after};
use super::{ACCOUNT, TABLE, create_table, engine, store_raw, uri};
use crate::MongoEngine;
use crate::data::data_collection_name;

/// Windows small enough that a few dozen items span several sweeps.
const SMALL: SweepWindows = SweepWindows {
    resume: 10,
    head: 5,
};

/// One sweep of the ordinary name `ttl` with [`SMALL`] windows; returns the
/// keys of the items it finds and deletes them, as the worker does.
pub(super) async fn sweep(engine: &MongoEngine, key_info: &TableKeyInfo) -> BTreeSet<String> {
    sweep_with(engine, key_info, 100, &[]).await
}

/// One sweep with [`SMALL`] windows and a batch of `limit` items; returns
/// the keys of the items it finds and deletes them, except those in `keep`,
/// whose delete fails every time.
pub(super) async fn sweep_with(
    engine: &MongoEngine,
    key_info: &TableKeyInfo,
    limit: usize,
    keep: &[&str],
) -> BTreeSet<String> {
    let coll = engine
        .data_db
        .collection::<Document>(&data_collection_name(&key_info.table_id));
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs() as i64;
    let items = find_expired(&coll, "ttl", now, limit, SMALL)
        .await
        .expect("sweep");
    let mut found = BTreeSet::new();
    for item in items {
        let Some(AttributeValue::S(pk)) = item.get("pk") else {
            panic!("item without a string pk");
        };
        if !keep.contains(&pk.as_str()) {
            coll.delete_one(doc! { "item_data.pk.S": pk })
                .await
                .expect("delete");
        }
        found.insert(pk.clone());
    }
    found
}

/// The resume key of the table's sweep.
pub(super) fn resume_key(engine: &MongoEngine, key_info: &TableKeyInfo) -> Option<String> {
    resume_after(
        &engine
            .data_db
            .collection::<Document>(&data_collection_name(&key_info.table_id))
            .namespace()
            .to_string(),
    )
}

/// 100 future 11-digit values sort ahead of an expired epoch. Each sweep
/// reads one window after the resume key, so the sweep reaches the expired
/// item within one sweep per window of items ahead of it, not in the first.
#[tokio::test]
async fn the_sweep_resumes_past_each_window_to_an_expired_item() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    for i in 0..100 {
        let n = format!("1{i:010}");
        store_raw(&engine, &key_info, &format!("ahead-{i:03}"), "ttl", &n).await;
    }
    store_raw(&engine, &key_info, "expired", "ttl", "1700000000").await;

    let mut sweeps = 0;
    let mut keys = Vec::new();
    let found = loop {
        sweeps += 1;
        let found = sweep(&engine, &key_info).await;
        keys.push(resume_key(&engine, &key_info));
        if !found.is_empty() || sweeps == 12 {
            break found;
        }
    };
    let want: BTreeSet<String> = ["expired".to_owned()].into();
    assert_eq!(found, want, "after {sweeps} sweeps, resume keys {keys:?}");
    assert!(
        sweeps >= 10,
        "found in sweep {sweeps}, before the windows reached it"
    );
    assert_eq!(
        keys[0].as_deref(),
        Some("10000000009"),
        "resume key after one window"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// Once the resume key reaches the end of the index, the next sweep starts
/// from the start again: an item that expires behind the resume key, past
/// the head window, is found after the wrap.
#[tokio::test]
async fn the_sweep_wraps_to_the_start_after_the_end_of_the_index() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    // 20 future values ahead of a current epoch and 25 after it, so the
    // last window of a cycle runs past the end of the index; and 200 items
    // without the TTL attribute, which are not in the index.
    for i in 0..20 {
        let ahead = format!("1{i:010}");
        store_raw(&engine, &key_info, &format!("ahead-{i:02}"), "ttl", &ahead).await;
    }
    for i in 0..25 {
        let after = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("after-{i:02}"), "ttl", &after).await;
    }
    for i in 0..200 {
        store_raw(&engine, &key_info, &format!("other-{i:03}"), "other", "1").await;
    }
    // Sweep until the resume key is past every current epoch.
    let mut sweeps = 0;
    while resume_key(&engine, &key_info).is_none_or(|k| k.as_str() < "18") {
        sweeps += 1;
        assert!(
            sweeps <= 5,
            "resume key {:?}",
            resume_key(&engine, &key_info)
        );
        assert!(sweep(&engine, &key_info).await.is_empty());
    }
    // An expired item now sorts behind the resume key and past the head.
    store_raw(&engine, &key_info, "expired", "ttl", "1700000000").await;
    let mut found = BTreeSet::new();
    for _ in 0..6 {
        found = sweep(&engine, &key_info).await;
        if !found.is_empty() {
            break;
        }
    }
    let want: BTreeSet<String> = ["expired".to_owned()].into();
    assert_eq!(
        found,
        want,
        "resume key {:?}",
        resume_key(&engine, &key_info)
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// An item that expires at the head of the index is found by the next
/// sweep, wherever the resume key stands.
#[tokio::test]
async fn the_sweep_reads_the_head_of_the_index_every_time() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    for i in 0..40 {
        let n = format!("3{i:010}");
        store_raw(&engine, &key_info, &format!("future-{i:02}"), "ttl", &n).await;
    }
    for _ in 0..2 {
        assert!(sweep(&engine, &key_info).await.is_empty());
    }
    let resume = resume_key(&engine, &key_info);
    assert_eq!(resume.as_deref(), Some("30000000019"), "two windows read");
    store_raw(
        &engine,
        &key_info,
        "expired",
        "ttl",
        &(now - 3_600).to_string(),
    )
    .await;
    let want: BTreeSet<String> = ["expired".to_owned()].into();
    assert_eq!(
        sweep(&engine, &key_info).await,
        want,
        "resume key {resume:?}"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// TTL writes after the recorded text push the end of the index back every
/// sweep, so the cycle ends at the text it recorded when it started
/// instead: an expired item behind the key and past the head window is found
/// after the cycle.
#[tokio::test]
async fn the_sweep_wraps_at_its_recorded_text_while_writes_land_ahead() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    // Six texts the sweep keeps fill the head window.
    for i in 0..6 {
        let n = format!("-{}", i + 1);
        store_raw(&engine, &key_info, &format!("negative-{i}"), "ttl", &n).await;
    }
    let mut written = 0;
    for _ in 0..20 {
        let n = format!("19{written:09}");
        store_raw(
            &engine,
            &key_info,
            &format!("future-{written:03}"),
            "ttl",
            &n,
        )
        .await;
        written += 1;
    }
    assert!(sweep(&engine, &key_info).await.is_empty());
    store_raw(&engine, &key_info, "expired", "ttl", "1700000000").await;
    let mut found = BTreeSet::new();
    let mut sweeps = 0;
    while found.is_empty() && sweeps < 10 {
        // More future items than one window holds, ahead of the key.
        for _ in 0..11 {
            let n = format!("19{written:09}");
            store_raw(
                &engine,
                &key_info,
                &format!("future-{written:03}"),
                "ttl",
                &n,
            )
            .await;
            written += 1;
        }
        sweeps += 1;
        found = sweep(&engine, &key_info).await;
    }
    let want: BTreeSet<String> = ["expired".to_owned()].into();
    assert_eq!(
        found,
        want,
        "after {sweeps} sweeps, resume key {:?}",
        resume_key(&engine, &key_info)
    );
    assert!(sweeps <= 4, "found at sweep {sweeps}");

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// Dropping the TTL index forgets the table's resume key.
#[tokio::test]
async fn dropping_the_ttl_index_forgets_the_resume_key() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    for i in 0..20 {
        let n = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("after-{i:02}"), "ttl", &n).await;
    }
    assert!(sweep(&engine, &key_info).await.is_empty());
    assert_eq!(
        resume_key(&engine, &key_info).as_deref(),
        Some("18000000009")
    );
    engine
        .drop_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("drop TTL index");
    assert_eq!(resume_key(&engine, &key_info), None);

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// A cycle records the index's last text when it starts and ends once a
/// window reaches it, however many items the table holds and however many
/// TTL writes sort after that text.
#[tokio::test]
async fn the_cycle_ends_at_the_text_recorded_when_it_starts() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    for i in 0..25 {
        let n = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("first-{i:02}"), "ttl", &n).await;
    }
    assert!(sweep(&engine, &key_info).await.is_empty());
    for i in 0..30 {
        let n = format!("19{i:09}");
        store_raw(&engine, &key_info, &format!("later-{i:02}"), "ttl", &n).await;
    }
    let mut keys = Vec::new();
    for _ in 0..2 {
        assert!(sweep(&engine, &key_info).await.is_empty());
        keys.push(resume_key(&engine, &key_info));
    }
    assert_eq!(
        keys,
        [Some("18000000019".to_owned()), None],
        "the third window reaches 18000000024, the last text when the cycle started"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// TTL writes that land between the resume key and an expired item, up to
/// half a window a sweep, land in one of the cycle's windows and do not
/// keep the key from reaching the item within the cycle.
#[tokio::test]
async fn the_sweep_reaches_an_item_behind_writes_between_the_key_and_it() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    for per_sweep in [1_u64, 3, 5] {
        let engine = engine(&uri).await;
        let key_info = create_table(&engine).await;
        engine
            .create_ttl_index(ACCOUNT, TABLE, "ttl")
            .await
            .expect("TTL index");
        for i in 0..200 {
            let n = format!("18{i:09}");
            store_raw(&engine, &key_info, &format!("future-{i:03}"), "ttl", &n).await;
        }
        // Last in text order.
        store_raw(&engine, &key_info, "expired", "ttl", "999999999").await;
        // The first sweep starts the cycle with 201 + per_sweep keys: 21
        // windows.
        let bound = (201 + per_sweep).div_ceil(10);
        let mut written = 0_u64;
        let mut sweeps = 0;
        let found = loop {
            for _ in 0..per_sweep {
                let n = format!("19{written:09}");
                store_raw(
                    &engine,
                    &key_info,
                    &format!("between-{written:04}"),
                    "ttl",
                    &n,
                )
                .await;
                written += 1;
            }
            sweeps += 1;
            let found = sweep(&engine, &key_info).await;
            if !found.is_empty() || sweeps == bound {
                break found;
            }
        };
        let want: BTreeSet<String> = ["expired".to_owned()].into();
        assert_eq!(
            found,
            want,
            "{per_sweep} writes a sweep, {sweeps} sweeps, resume key {:?}",
            resume_key(&engine, &key_info)
        );
        engine.catalog_db.drop().await.expect("drop catalog");
        engine.data_db.drop().await.expect("drop data");
    }
}

/// Deleting the table forgets its resume key.
#[tokio::test]
async fn deleting_the_table_forgets_the_resume_key() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    let engine = engine(&uri).await;
    let key_info = create_table(&engine).await;
    engine
        .create_ttl_index(ACCOUNT, TABLE, "ttl")
        .await
        .expect("TTL index");
    for i in 0..20 {
        let n = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("after-{i:02}"), "ttl", &n).await;
    }
    assert!(sweep(&engine, &key_info).await.is_empty());
    assert_eq!(
        resume_key(&engine, &key_info).as_deref(),
        Some("18000000009")
    );
    engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect("delete table");
    assert_eq!(resume_key(&engine, &key_info), None);

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// TTL writes between the resume key and the recorded text, one window a
/// sweep or more, land in one of the cycle's windows and do not lengthen
/// the cycle, so an expired item behind the key and past the head window is
/// found by the next cycle.
#[tokio::test]
async fn the_cycle_ends_while_writes_land_before_its_recorded_text() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    for per_sweep in [10_u64, 11, 20] {
        let engine = engine(&uri).await;
        let key_info = create_table(&engine).await;
        engine
            .create_ttl_index(ACCOUNT, TABLE, "ttl")
            .await
            .expect("TTL index");
        // Six texts the sweep keeps fill the head window.
        for i in 0..6 {
            let n = format!("-{}", i + 1);
            store_raw(&engine, &key_info, &format!("negative-{i}"), "ttl", &n).await;
        }
        for i in 0..200 {
            let n = format!("18{i:09}");
            store_raw(&engine, &key_info, &format!("future-{i:03}"), "ttl", &n).await;
        }
        assert!(sweep(&engine, &key_info).await.is_empty());
        store_raw(&engine, &key_info, "expired", "ttl", "1700000000").await;
        // 206 keys when the cycle started: 21 windows, the first read by
        // the sweep above, then the first window of the next cycle.
        let bound = 20 + 1;
        let mut written = 0_u64;
        let mut sweeps = 0;
        let found = loop {
            // Texts between 18000000198 and the recorded 18000000199.
            for _ in 0..per_sweep {
                let n = format!("18000000198{written:05}");
                store_raw(
                    &engine,
                    &key_info,
                    &format!("between-{written:05}"),
                    "ttl",
                    &n,
                )
                .await;
                written += 1;
            }
            sweeps += 1;
            let found = sweep(&engine, &key_info).await;
            if !found.is_empty() || sweeps == bound {
                break found;
            }
        };
        let want: BTreeSet<String> = ["expired".to_owned()].into();
        assert_eq!(
            found,
            want,
            "{per_sweep} writes a sweep, {sweeps} sweeps, resume key {:?}",
            resume_key(&engine, &key_info)
        );
        engine.catalog_db.drop().await.expect("drop catalog");
        engine.data_db.drop().await.expect("drop data");
    }
}
