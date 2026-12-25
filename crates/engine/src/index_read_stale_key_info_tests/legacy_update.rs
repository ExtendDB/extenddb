// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The legacy `AttributeUpdates` empty index key check, against SQLite under
//! [`DataReadMiss`] with `update_item_checks_legacy_index_keys` forced each
//! way (issue #423).
//!
//! When the storage layer says it checks, the engine passes the request on
//! and the storage layer refuses it. When it says it does not, the engine
//! refuses the request and storage never sees it. Either way the answer is
//! the PutItem wording that names the index, and a statement over the item
//! size limit gets the size answer first, as Amazon DynamoDB answers both
//! (us-east-1, 2026-12-17).

use std::sync::atomic::Ordering;

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use super::{TABLE, call, on_double};

const EMPTY_KEY: &str = "One or more parameter values are not valid. A value specified for a \
                         secondary index key is not supported. The AttributeValue for a key \
                         attribute cannot contain an empty string value. IndexName: gsi1, \
                         IndexKey: g";
const TOO_BIG: &str = "Item size to update has exceeded the maximum allowed size";

fn legacy_put(big: bool) -> Value {
    let mut updates = json!({"g": {"Action": "PUT", "Value": {"S": ""}}});
    if big {
        updates["big"] = json!({"Action": "PUT", "Value": {"S": "x".repeat(409_600)}});
    }
    json!({
        "TableName": TABLE,
        "Key": {"pk": {"S": "a"}},
        "AttributeUpdates": updates
    })
}

fn assert_validation(answer: Result<Value, DynamoDbError>, expected: &str, what: &str) {
    match answer {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(msg, expected, "{what}"),
        other => panic!("{what}: expected ValidationException {expected:?}, got {other:?}"),
    }
}

/// Runs both shapes with the flag forced to `storage_checks` and returns how
/// many UpdateItem calls reached storage.
async fn run(storage_checks: bool) -> usize {
    let (ctx, _invalidations, storage) = on_double().await;
    *storage.legacy_checks.lock().unwrap() = Some(storage_checks);
    storage.updates.store(0, Ordering::SeqCst);
    let what = format!("storage checks: {storage_checks}");
    assert_validation(
        call(&ctx, "UpdateItem", legacy_put(false)).await,
        EMPTY_KEY,
        &format!("empty key, {what}"),
    );
    assert_validation(
        call(&ctx, "UpdateItem", legacy_put(true)).await,
        TOO_BIG,
        &format!("empty key beside an over-limit statement, {what}"),
    );
    let stored = call(
        &ctx,
        "GetItem",
        json!({"TableName": TABLE, "Key": {"pk": {"S": "a"}}}),
    )
    .await
    .expect("GetItem");
    assert!(stored.get("Item").is_none(), "{what}: nothing is stored");
    storage.updates.load(Ordering::SeqCst)
}

#[tokio::test]
async fn sqlite_says_it_checks_and_the_double_passes_that_on() {
    let (ctx, _invalidations, storage) = on_double().await;
    assert!(storage.inner.update_item_checks_legacy_index_keys());
    assert!(ctx.storage.update_item_checks_legacy_index_keys());
}

#[tokio::test]
async fn a_storage_layer_that_checks_gets_the_request_and_refuses_it() {
    assert_eq!(run(true).await, 2, "both requests reach storage");
}

#[tokio::test]
async fn a_storage_layer_that_does_not_check_never_sees_the_request() {
    assert_eq!(run(false).await, 0, "the engine refuses both requests");
}
