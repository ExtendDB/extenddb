// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_ttl` writes only to the TTL state the engine checked the request
//! against. The engine reads the state, checks the request, then writes, so a
//! second request that passed the same check must not overwrite the first.

use extenddb_core::types::TimeToLiveStatus;
use extenddb_storage::error::StorageError;
use extenddb_storage::{MetadataEngine, TableEngine};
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
/// other: the second is refused and the first stays in force.
#[tokio::test]
async fn a_second_enable_does_not_replace_the_first() {
    let engine = engine().await;
    table(&engine).await;
    engine
        .update_ttl(ACCOUNT, TABLE, "ttl", true)
        .await
        .expect("first enable");
    let second = engine.update_ttl(ACCOUNT, TABLE, "expires", true).await;
    assert!(
        matches!(second, Err(StorageError::ConditionFailed(_))),
        "{second:?}"
    );
    assert_eq!(
        stored(&engine).await,
        (TimeToLiveStatus::Enabled, Some("ttl".to_owned()))
    );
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
