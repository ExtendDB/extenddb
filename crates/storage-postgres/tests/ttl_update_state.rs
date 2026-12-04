// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! `update_ttl` writes only to the TTL state the engine checked the request
//! against. The engine reads the state, checks the request, then writes, so a
//! second request that passed the same check must not overwrite the first.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component, pointing at a server whose role may create and drop databases.
//! Without it every test here reports a skip and passes.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use extenddb_core::types::TimeToLiveStatus;
use extenddb_storage::MetadataEngine;
use extenddb_storage::error::StorageError;
use fixture::*;

const TABLE: &str = "t_ttl_update_state";

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

async fn table(s: &Scratch) {
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    activate(s, TABLE).await;
}

async fn stored(s: &Scratch) -> (TimeToLiveStatus, Option<String>) {
    let d = s
        .engine
        .describe_ttl(ACCOUNT, TABLE)
        .await
        .expect("describe");
    (d.time_to_live_status, d.attribute_name)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_enable_does_not_replace_the_first() {
    if base_conn().is_none() {
        return skip("a_second_enable_does_not_replace_the_first");
    }
    let s = scratch().await;
    table(&s).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("first enable");
    let second = s.engine.update_ttl(ACCOUNT, TABLE, "expires", true).await;
    assert!(
        matches!(second, Err(StorageError::ConditionFailed(_))),
        "{second:?}"
    );
    let (_, name) = stored(&s).await;
    assert_eq!(name.as_deref(), Some("ttl"));
    s.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_disable_is_refused() {
    if base_conn().is_none() {
        return skip("a_second_disable_is_refused");
    }
    let s = scratch().await;
    table(&s).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("enable");
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", false)
        .await
        .expect("first disable");
    let second = s.engine.update_ttl(ACCOUNT, TABLE, "ttl", false).await;
    assert!(
        matches!(second, Err(StorageError::ConditionFailed(_))),
        "{second:?}"
    );
    assert_eq!(stored(&s).await, (TimeToLiveStatus::Disabled, None));
    s.cleanup().await;
}

/// A disable that read "enabled on a" reaches `update_ttl` after TTL was
/// disabled and enabled on "b": it is refused and "b" stays in force.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_disable_does_not_turn_off_another_attribute() {
    if base_conn().is_none() {
        return skip("a_stale_disable_does_not_turn_off_another_attribute");
    }
    let s = scratch().await;
    table(&s).await;
    for (name, enabled) in [("a", true), ("a", false), ("b", true)] {
        s.engine
            .update_ttl(ACCOUNT, TABLE, name, enabled)
            .await
            .expect("update");
    }
    let stale = s.engine.update_ttl(ACCOUNT, TABLE, "a", false).await;
    assert!(
        matches!(stale, Err(StorageError::ConditionFailed(_))),
        "{stale:?}"
    );
    // PostgreSQL reports ENABLING until the index is ready; either way TTL
    // stays on for "b".
    let (status, name) = stored(&s).await;
    assert_ne!(status, TimeToLiveStatus::Disabled);
    assert_eq!(name.as_deref(), Some("b"));
    s.cleanup().await;
}
