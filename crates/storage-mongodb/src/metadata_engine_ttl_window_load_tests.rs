// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL sweep's cycle under load on a live MongoDB replica set: TTL
//! writes between the resume key and an expired item, a window that fills
//! the batch, newly expired items that keep filling it, and a batch of
//! items that are never deleted.

use std::collections::BTreeSet;

use extenddb_storage::MetadataEngine;

use super::window_tests::{resume_key, sweep, sweep_with};
use super::{ACCOUNT, TABLE, create_table, engine, store_raw, uri};

/// TTL writes that land between the resume key and an expired item, half a
/// window a sweep or more, at texts above every earlier write, do not keep
/// the key from the item: the windows of a cycle are fixed when it starts,
/// so the item, behind six texts that fill the head window, is reached
/// within the cycle's sweeps however many writes land in its window.
#[tokio::test]
async fn the_sweep_reaches_an_item_behind_half_a_window_or_more_of_writes_a_sweep() {
    let Some(uri) = uri() else {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set \
             to test against."
        );
        return;
    };
    for per_sweep in [6_u64, 10, 20, 50] {
        let engine = engine(&uri).await;
        let key_info = create_table(&engine).await;
        engine
            .create_ttl_index(ACCOUNT, TABLE, "ttl")
            .await
            .expect("TTL index");
        for i in 0..6 {
            let n = format!("-{}", i + 1);
            store_raw(&engine, &key_info, &format!("negative-{i}"), "ttl", &n).await;
        }
        for i in 0..200 {
            let n = format!("18{i:09}");
            store_raw(&engine, &key_info, &format!("future-{i:03}"), "ttl", &n).await;
        }
        // Last in text order, after every write below.
        store_raw(&engine, &key_info, "expired", "ttl", "999999999").await;
        // 207 keys when the first sweep starts the cycle: 21 windows.
        let bound = 207_u64.div_ceil(10);
        let mut written = 0_u64;
        let mut sweeps = 0;
        let found = loop {
            sweeps += 1;
            let found = sweep(&engine, &key_info).await;
            if !found.is_empty() || sweeps == bound {
                break found;
            }
            for _ in 0..per_sweep {
                let n = format!("19{written:09}");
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

/// A window that holds more expired items than the batch keeps the resume
/// key, so the next sweep reads the rest of that window before the key
/// moves past it.
#[tokio::test]
async fn a_window_that_fills_the_batch_keeps_the_key() {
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
    // In text order: 10 futures, which fill the first window and the head
    // window, then 5 expired items and 10 more futures.
    for i in 0..10 {
        let n = format!("17{i:09}");
        store_raw(&engine, &key_info, &format!("first-{i}"), "ttl", &n).await;
    }
    for i in 0..5 {
        let n = format!("17000000{}", 10 + i);
        store_raw(&engine, &key_info, &format!("expired-{i}"), "ttl", &n).await;
    }
    for i in 0..10 {
        let n = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("later-{i}"), "ttl", &n).await;
    }
    assert!(sweep_with(&engine, &key_info, 3, &[]).await.is_empty());
    assert_eq!(
        resume_key(&engine, &key_info).as_deref(),
        Some("17000000009")
    );
    let first = sweep_with(&engine, &key_info, 3, &[]).await;
    assert_eq!(first.len(), 3, "a full batch: {first:?}");
    assert_eq!(
        resume_key(&engine, &key_info).as_deref(),
        Some("17000000009"),
        "a full batch keeps the key"
    );
    let second = sweep_with(&engine, &key_info, 3, &[]).await;
    let all: BTreeSet<String> = first.union(&second).cloned().collect();
    let want: BTreeSet<String> = (0..5).map(|i| format!("expired-{i}")).collect();
    assert_eq!(all, want, "the rest of the window is read next sweep");
    assert_eq!(
        resume_key(&engine, &key_info).as_deref(),
        Some("18000000004"),
        "the key moves to the window's end"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// A window whose expired items are found but never deleted fills the
/// batch with the same items. The key holds after the first full sweep and
/// after the first that repeats it, and the second repeat moves it past
/// the window, so the cycle ends
/// and an item that expired later behind the key, past the head window, is
/// found by the first window of the next cycle, at sweep 7.
#[tokio::test]
async fn a_window_whose_items_are_not_deleted_is_passed_after_two_repeats() {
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
    for i in 0..30 {
        let n = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("future-{i:02}"), "ttl", &n).await;
    }
    let stuck = ["stuck-0", "stuck-1", "stuck-2"];
    for (i, pk) in stuck.iter().enumerate() {
        store_raw(&engine, &key_info, pk, "ttl", &format!("99999999{i}")).await;
    }
    // 39 keys when the cycle starts: 4 windows. The fourth fills the batch
    // at sweeps 4, 5 and 6; sweep 7 starts the next cycle.
    let bound = 7;
    let mut sweeps = 0;
    let mut keys = Vec::new();
    let found = loop {
        sweeps += 1;
        let found = sweep_with(&engine, &key_info, 3, &stuck).await;
        keys.push(resume_key(&engine, &key_info));
        if sweeps == 3 {
            // Behind the key, which is past the third window.
            store_raw(&engine, &key_info, "late", "ttl", "1000000000").await;
        }
        if found.contains("late") || sweeps == bound {
            break found;
        }
    };
    assert!(
        found.contains("late") && sweeps == bound,
        "after {sweeps} sweeps, found {found:?}, resume keys {keys:?}"
    );
    let held = Some("18000000023".to_owned());
    assert_eq!(
        keys[3..6],
        [held.clone(), held.clone(), None],
        "the key holds at sweeps 4 and 5 and the cycle ends at sweep 6"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

/// Newly expired items that land where expiry times sort, two a sweep
/// against a batch of 3, fill the batch in that window for several sweeps
/// while each sweep deletes them. The key holds while the batch makes
/// progress, so an expired item that sorts last, written after sweep 10 and
/// behind 50 kept texts that fill the head window, is reached by the cycle
/// that starts after it. A cap on a cycle's sweeps cuts every such cycle at
/// the window, and the item is never reached.
#[tokio::test]
async fn the_key_holds_while_newly_expired_items_fill_the_batch() {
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
    for i in 0..50 {
        let n = format!("-{}", i + 1);
        store_raw(&engine, &key_info, &format!("negative-{i:02}"), "ttl", &n).await;
    }
    for i in 0..20 {
        let n = format!("18{i:09}");
        store_raw(&engine, &key_info, &format!("future-{i:02}"), "ttl", &n).await;
    }
    // Reached at sweep 35: the cycle that starts after the item is written
    // holds the key on the window of newly expired items until it drains.
    let bound = 35;
    let mut written = 0_u64;
    let mut sweeps = 0;
    let mut keys = Vec::new();
    let found = loop {
        sweeps += 1;
        let found = sweep_with(&engine, &key_info, 3, &[]).await;
        keys.push(resume_key(&engine, &key_info));
        if found.contains("target") || sweeps == bound {
            break found;
        }
        // Expired, between the kept texts and the futures.
        for _ in 0..2 {
            let n = format!("1{written:09}");
            store_raw(
                &engine,
                &key_info,
                &format!("expired-{written:04}"),
                "ttl",
                &n,
            )
            .await;
            written += 1;
        }
        if sweeps == 10 {
            store_raw(&engine, &key_info, "target", "ttl", "999999999").await;
        }
    };
    assert!(
        found.contains("target"),
        "after {sweeps} sweeps, resume keys {keys:?}"
    );

    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}
