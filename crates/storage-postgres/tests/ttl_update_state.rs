// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! `update_ttl` writes a disable only to the TTL state the engine checked the
//! request against. The engine reads the state, checks the request, then
//! writes, so a second disable that passed the same check must not overwrite
//! the first. An enable has no condition.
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

/// Two enables that both read "TTL off" reach `update_ttl` one after the
/// other: both apply and the second is in force. DynamoDB let both succeed in
/// 7 of 13 measured rounds.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_enable_replaces_the_first() {
    if base_conn().is_none() {
        return skip("a_second_enable_replaces_the_first");
    }
    let s = scratch().await;
    table(&s).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("first enable");
    s.engine
        .update_ttl(ACCOUNT, TABLE, "expires", true)
        .await
        .expect("second enable");
    let (_, name) = stored(&s).await;
    assert_eq!(name.as_deref(), Some("expires"));
    s.cleanup().await;
}

/// A table that is not `ACTIVE` or `DELETING` keeps `TableNotActive`, so the
/// engine does not read the TTL state again and answer a retry.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_is_not_active_returns_table_not_active() {
    if base_conn().is_none() {
        return skip("a_table_that_is_not_active_returns_table_not_active");
    }
    let s = scratch().await;
    table(&s).await;
    sqlx::query("UPDATE tables SET table_status = 'UPDATING' WHERE table_name = $1")
        .bind(TABLE)
        .execute(&s.db)
        .await
        .expect("set the status");
    for (name, enabled) in [("ttl", true), ("ttl", false)] {
        let r = s.engine.update_ttl(ACCOUNT, TABLE, name, enabled).await;
        assert!(matches!(r, Err(StorageError::TableNotActive(_))), "{r:?}");
    }
    s.cleanup().await;
}

/// A `DELETING` table gets the same answer as an `ACTIVE` one: a stale disable
/// is a lost race (`ConditionFailed`), not `TableNotActive`, so the engine
/// reads the state again. A disable naming the attribute in force applies.
#[tokio::test(flavor = "multi_thread")]
async fn a_stale_disable_on_a_deleting_table_is_a_lost_race() {
    if base_conn().is_none() {
        return skip("a_stale_disable_on_a_deleting_table_is_a_lost_race");
    }
    let s = scratch().await;
    table(&s).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "b", true)
        .await
        .expect("enable");
    sqlx::query("UPDATE tables SET table_status = 'DELETING' WHERE table_name = $1")
        .bind(TABLE)
        .execute(&s.db)
        .await
        .expect("set the status");
    let stale = s.engine.update_ttl(ACCOUNT, TABLE, "a", false).await;
    assert!(
        matches!(stale, Err(StorageError::ConditionFailed(_))),
        "{stale:?}"
    );
    s.engine
        .update_ttl(ACCOUNT, TABLE, "b", false)
        .await
        .expect("a disable naming the attribute in force applies");
    assert_eq!(stored(&s).await, (TimeToLiveStatus::Disabled, None));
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
