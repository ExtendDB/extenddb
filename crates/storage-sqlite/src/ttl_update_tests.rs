// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_ttl` writes only to the TTL state the engine checked the request
//! against. The engine reads the state, checks the request, then writes, so a
//! second request that passed the same check must not overwrite the first.

use extenddb_core::types::TimeToLiveStatus;
use extenddb_storage::MetadataEngine;
use extenddb_storage::error::StorageError;
use serde_json::json;

use crate::restore_job_tests::{ACCOUNT, engine};
use crate::store::SqliteEngine;

const TABLE: &str = "ttl-writes";

async fn table(engine: &SqliteEngine) {
    let input: extenddb_core::types::CreateTableInput = serde_json::from_value(json!({
        "TableName": TABLE,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("input");
    engine
        .create_table_impl(ACCOUNT, input, false)
        .await
        .expect("create table");
}

async fn stored(engine: &SqliteEngine) -> (TimeToLiveStatus, Option<String>) {
    let d = engine.describe_ttl(ACCOUNT, TABLE).await.expect("describe");
    (d.time_to_live_status, d.attribute_name)
}

/// Two enables that both read "TTL off" reach `update_ttl` one after the
/// other: both apply and the second is in force, as DynamoDB lets two
/// concurrent enables both succeed.
#[tokio::test]
async fn a_second_enable_replaces_the_first() {
    let engine = engine().await;
    table(&engine).await;
    engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("first enable");
    engine
        .update_ttl(ACCOUNT, TABLE, "expires", true)
        .await
        .expect("second enable");
    assert_eq!(
        stored(&engine).await,
        (TimeToLiveStatus::Enabled, Some("expires".to_owned()))
    );
}

/// A table that is not `ACTIVE` keeps `TableNotActive`, whatever the TTL
/// state, so the engine does not read the state again and answer a retry.
#[tokio::test]
async fn a_table_that_is_not_active_returns_table_not_active() {
    let engine = engine().await;
    table(&engine).await;
    sqlx::query("UPDATE tables SET table_status = 'UPDATING' WHERE table_name = ?")
        .bind(TABLE)
        .execute(&engine.pool)
        .await
        .expect("set the status");
    for (name, enabled) in [("ttl", true), ("ttl", false)] {
        let r = engine.update_ttl(ACCOUNT, TABLE, name, enabled).await;
        assert!(matches!(r, Err(StorageError::TableNotActive(_))), "{r:?}");
    }
}

/// Two disables that both read "TTL on": the second is refused.
#[tokio::test]
async fn a_second_disable_is_refused() {
    let engine = engine().await;
    table(&engine).await;
    engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("enable");
    engine
        .update_ttl(ACCOUNT, TABLE, "ttl", false)
        .await
        .expect("first disable");
    let second = engine.update_ttl(ACCOUNT, TABLE, "ttl", false).await;
    assert!(
        matches!(second, Err(StorageError::ConditionFailed(_))),
        "{second:?}"
    );
    assert_eq!(stored(&engine).await, (TimeToLiveStatus::Disabled, None));
}

/// A disable and a re-enable still work in turn, and a missing table keeps
/// its own error.
#[tokio::test]
async fn enable_disable_enable_and_a_missing_table() {
    let engine = engine().await;
    table(&engine).await;
    for (name, enabled) in [("a", true), ("a", false), ("b", true)] {
        engine
            .update_ttl(ACCOUNT, TABLE, name, enabled)
            .await
            .expect("update");
    }
    assert_eq!(
        stored(&engine).await,
        (TimeToLiveStatus::Enabled, Some("b".to_owned()))
    );
    let missing = engine.update_ttl(ACCOUNT, "nope", "a", true).await;
    assert!(
        matches!(missing, Err(StorageError::TableNotFound(_))),
        "{missing:?}"
    );
}

/// A disable that read "enabled on a" reaches `update_ttl` after TTL was
/// disabled and enabled on "b": it is refused and "b" stays in force.
#[tokio::test]
async fn a_stale_disable_does_not_turn_off_another_attribute() {
    let engine = engine().await;
    table(&engine).await;
    for (name, enabled) in [("a", true), ("a", false), ("b", true)] {
        engine
            .update_ttl(ACCOUNT, TABLE, name, enabled)
            .await
            .expect("update");
    }
    let stale = engine.update_ttl(ACCOUNT, TABLE, "a", false).await;
    assert!(
        matches!(stale, Err(StorageError::ConditionFailed(_))),
        "{stale:?}"
    );
    assert_eq!(
        stored(&engine).await,
        (TimeToLiveStatus::Enabled, Some("b".to_owned()))
    );
}

/// A table that is `DELETING` takes an enable, as on main, and a stale disable
/// on it is refused with `ConditionFailed` like on an `ACTIVE` table, so the
/// engine answers from the state it reads again, not with `TableNotActive`.
#[tokio::test]
async fn a_stale_disable_on_a_deleting_table_is_a_lost_race() {
    let engine = engine().await;
    table(&engine).await;
    engine
        .update_ttl(ACCOUNT, TABLE, "b", true)
        .await
        .expect("enable");
    sqlx::query("UPDATE tables SET table_status = 'DELETING' WHERE table_name = ?")
        .bind(TABLE)
        .execute(&engine.pool)
        .await
        .expect("set the status");
    let stale = engine.update_ttl(ACCOUNT, TABLE, "a", false).await;
    assert!(
        matches!(stale, Err(StorageError::ConditionFailed(_))),
        "{stale:?}"
    );
    engine
        .update_ttl(ACCOUNT, TABLE, "b", false)
        .await
        .expect("a disable naming the attribute in force applies");
    assert_eq!(stored(&engine).await, (TimeToLiveStatus::Disabled, None));
}
