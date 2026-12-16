// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateTimeToLive` against the SQLite backend in process.
//!
//! The first two tests poll two requests together on one task. Both read the
//! TTL state before either writes, so each passes the state check. A disable
//! applies only once. An enable has no condition, so both enables succeed.
//!
//! The next two tests send their requests one after the other and check the
//! answer to a request that names another attribute than the one in force.
//!
//! The last test refuses the write itself, through a storage wrapper, and
//! checks the answer the handler gives from the state it reads afterwards.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use extenddb_core::error::DynamoDbError;
use extenddb_storage::StorageEngine;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::index_read_stale_key_info_tests::data_read_miss::DataReadMiss;
use crate::{OperationContext, dispatch};

const TABLE: &str = "ttl-race";
const SERVER: &str = "127.0.0.1:8000";

async fn context() -> OperationContext {
    context_over(|engine| engine).await
}

/// A context whose storage is `wrap` applied to the SQLite engine.
async fn context_over(
    wrap: impl FnOnce(Arc<dyn StorageEngine>) -> Arc<dyn StorageEngine>,
) -> OperationContext {
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 1,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(
        &config,
        "us-east-1",
        ServerComponentsOptions::default(),
    )
    .await
    .expect("an in-memory catalog opens");
    let settings = components.catalog_store;
    settings
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .expect("the delay is set");
    let account_id = settings
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    let ctx = crate::test_context::context_on(wrap(components.engine), &account_id);
    call(
        &ctx,
        "CreateTable",
        json!({
            "TableName": TABLE,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await
    .expect("CreateTable");
    ctx
}

async fn call(ctx: &OperationContext, op: &str, body: Value) -> Result<Value, DynamoDbError> {
    dispatch(op, body, ctx, SERVER).await.map(|r| r.body)
}

fn spec(enabled: bool, name: &str) -> Value {
    json!({"TableName": TABLE,
        "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": name}})
}

async fn stored(ctx: &OperationContext) -> Value {
    call(ctx, "DescribeTimeToLive", json!({"TableName": TABLE}))
        .await
        .expect("DescribeTimeToLive")["TimeToLiveDescription"]
        .clone()
}

fn refusal(r: &Result<Value, DynamoDbError>) -> String {
    match r {
        Err(DynamoDbError::ValidationException(m)) => m.clone(),
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

/// Two enables naming different attributes on a table with TTL off both get
/// 200, as DynamoDB gave in 7 of 13 measured rounds, and one name is in force.
#[tokio::test]
async fn concurrent_enables_on_different_attributes_both_succeed() {
    let ctx = context().await;
    let (a, b) = tokio::join!(
        call(&ctx, "UpdateTimeToLive", spec(true, "ttl")),
        call(&ctx, "UpdateTimeToLive", spec(true, "expires")),
    );
    assert!(a.is_ok() && b.is_ok(), "both enables succeed: {a:?} {b:?}");
    let d = stored(&ctx).await;
    assert_eq!(d["TimeToLiveStatus"], "ENABLED", "{d}");
    assert!(
        d["AttributeName"] == "ttl" || d["AttributeName"] == "expires",
        "one name is in force: {d}"
    );
}

/// Two disables on a table with TTL on: one gets 200, the other the answer of
/// a disable on a table with TTL off.
#[tokio::test]
async fn concurrent_disables_apply_once() {
    let ctx = context().await;
    call(&ctx, "UpdateTimeToLive", spec(true, "ttl"))
        .await
        .expect("enable");
    let (a, b) = tokio::join!(
        call(&ctx, "UpdateTimeToLive", spec(false, "ttl")),
        call(&ctx, "UpdateTimeToLive", spec(false, "ttl")),
    );
    let loser = match (&a, &b) {
        (Ok(_), Err(_)) => &b,
        (Err(_), Ok(_)) => &a,
        _ => panic!("exactly one disable succeeds: {a:?} {b:?}"),
    };
    assert_eq!(refusal(loser), "TimeToLive is already disabled");
    assert_eq!(stored(&ctx).await["TimeToLiveStatus"], "DISABLED");
}

/// A disable that names another attribute than the one TTL is on is refused
/// with the different-attribute answer, and TTL stays on.
#[tokio::test]
async fn a_disable_naming_another_attribute_is_refused() {
    let ctx = context().await;
    call(&ctx, "UpdateTimeToLive", spec(true, "ttl"))
        .await
        .expect("enable");
    let r = call(&ctx, "UpdateTimeToLive", spec(false, "other")).await;
    assert_eq!(
        refusal(&r),
        "TimeToLive is active on a different AttributeName: current AttributeName is ttl"
    );
    let d = stored(&ctx).await;
    assert_eq!(d["TimeToLiveStatus"], "ENABLED", "{d}");
    assert_eq!(d["AttributeName"], "ttl", "{d}");
}

/// An enable that finds TTL on for another attribute is refused with the
/// different-attribute answer, never `already enabled`, and the attribute in
/// force does not change. The same attribute gets `already enabled`.
#[tokio::test]
async fn an_enable_naming_another_attribute_is_refused() {
    let ctx = context().await;
    call(&ctx, "UpdateTimeToLive", spec(true, "ttl"))
        .await
        .expect("enable");
    let r = call(&ctx, "UpdateTimeToLive", spec(true, "expires")).await;
    assert_eq!(
        refusal(&r),
        "TimeToLive is active on a different AttributeName: current AttributeName is ttl"
    );
    let r = call(&ctx, "UpdateTimeToLive", spec(true, "ttl")).await;
    assert_eq!(refusal(&r), "TimeToLive is already enabled");
    assert_eq!(stored(&ctx).await["AttributeName"], "ttl");
}

/// A refused write whose state read now lets the request pass is answered as
/// a write on a table that is not ACTIVE, as on main, for an enable and for a
/// disable. This goes through the handler: a handler that gave the retry
/// answer of `conflict_answer` here would pass the unit test of
/// `lost_write_answer` and fail this one.
#[tokio::test]
async fn a_refused_write_on_a_state_that_passes_is_a_table_not_active() {
    let slot = std::sync::Mutex::new(None);
    let ctx = context_over(|engine| {
        let wrapper = DataReadMiss::new(engine);
        *slot.lock().unwrap() = Some(wrapper.clone());
        wrapper
    })
    .await;
    let wrapper = slot.lock().unwrap().take().expect("the wrapper is kept");
    let not_active = format!("Table {TABLE} is not in ACTIVE state");
    let in_use = |r: Result<Value, DynamoDbError>| match r {
        Err(DynamoDbError::ResourceInUseException(m)) => m,
        other => panic!("expected a ResourceInUseException, got {other:?}"),
    };

    wrapper.ttl_refused.store(true, Ordering::SeqCst);
    let r = call(&ctx, "UpdateTimeToLive", spec(true, "ttl")).await;
    assert_eq!(in_use(r), not_active);
    assert_eq!(stored(&ctx).await["TimeToLiveStatus"], "DISABLED");

    wrapper.ttl_refused.store(false, Ordering::SeqCst);
    call(&ctx, "UpdateTimeToLive", spec(true, "ttl"))
        .await
        .expect("enable");
    wrapper.ttl_refused.store(true, Ordering::SeqCst);
    let r = call(&ctx, "UpdateTimeToLive", spec(false, "ttl")).await;
    assert_eq!(in_use(r), not_active);
    assert_eq!(stored(&ctx).await["TimeToLiveStatus"], "ENABLED");
}
