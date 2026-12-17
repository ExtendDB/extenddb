// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The UPDATING window checks every backend runs
//! (`extenddb_storage::update_window_conformance`): of capacity changes sent
//! at the same moment one applies, and a value equal to the stored one opens
//! no window. Also the index Create throughput check every backend runs
//! (`extenddb_storage::gsi_create_billing_conformance`).
//!
//! Needs `EXTENDDB_TEST_PG_CONNECTION_STRING` (host-only, e.g.
//! `postgres://user:pass@127.0.0.1:5432`); skips otherwise. The test builds
//! its own scratch database and drops it afterwards.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use fixture::*;

#[tokio::test]
async fn update_table_opens_one_window_for_changes_sent_together() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let db = s.db.clone();
    let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
        let db = db.clone();
        Box::pin(async move {
            sqlx::query("UPDATE settings SET value = $1 WHERE key = 'control_plane_delay_seconds'")
                .bind(value)
                .execute(&db)
                .await
                .expect("delay");
        })
    };
    extenddb_storage::update_window_conformance::run(&s.engine, ACCOUNT, "w", &set_delay).await;
    s.cleanup().await;
}

/// The index Create throughput check every backend runs
/// (`extenddb_storage::gsi_create_billing_conformance`).
#[tokio::test]
async fn update_table_checks_an_index_create_against_the_stored_billing_mode() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = scratch().await;
    let db = s.db.clone();
    let set_delay = move |value: &'static str| -> futures::future::BoxFuture<'static, ()> {
        let db = db.clone();
        Box::pin(async move {
            sqlx::query("UPDATE settings SET value = $1 WHERE key = 'control_plane_delay_seconds'")
                .bind(value)
                .execute(&db)
                .await
                .expect("delay");
        })
    };
    extenddb_storage::gsi_create_billing_conformance::run(&s.engine, ACCOUNT, "b", &set_delay)
        .await;
    s.cleanup().await;
}
