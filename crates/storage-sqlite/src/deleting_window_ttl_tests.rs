// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `UpdateTimeToLive` through the engine handler while a table is `DELETING`.
//!
//! In the window Amazon DynamoDB runs the TTL state checks first, then
//! refuses a request that would change the TTL with `ResourceInUseException`
//! `Attempt to change a resource which is still in use: Table <name> is being
//! deleted` (measured 2026-12-28 in us-east-1, six windows). The window is
//! produced by setting the catalog row to `DELETING` directly, as
//! `deleting_window_data_tests.rs` does.

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::TimeToLiveStatus;
use extenddb_engine::{BackupRuntime, OperationContext};
use extenddb_storage::MetadataEngine;
use serde_json::json;

use crate::SqliteEngine;

const ACCOUNT: &str = "000000000000";
const TABLE: &str = "ttl-window";
const IN_USE: &str =
    "Attempt to change a resource which is still in use: Table ttl-window is being deleted";
const ALREADY_ENABLED: &str = "TimeToLive is already enabled";
const ALREADY_DISABLED: &str = "TimeToLive is already disabled";
const OTHER_ATTRIBUTE: &str =
    "TimeToLive is active on a different AttributeName: current AttributeName is ttl";

/// An in-memory engine with one table `TABLE`, TTL enabled on `ttl` when
/// `enabled`, and the catalog row set to `status`.
async fn engine_with_table(enabled: bool, status: &str) -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    // A delay of 0 creates the table ACTIVE.
    sqlx::query("INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')")
        .execute(&engine.pool)
        .await
        .expect("set the control-plane delay");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
        .bind(ACCOUNT)
        .execute(&engine.pool)
        .await
        .expect("account");
    let input = serde_json::from_value(json!({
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
    if enabled {
        engine
            .update_ttl(ACCOUNT, TABLE, "ttl", true)
            .await
            .expect("enable TTL while ACTIVE");
    }
    sqlx::query("UPDATE tables SET table_status = ? WHERE table_name = ?")
        .bind(status)
        .bind(TABLE)
        .execute(&engine.pool)
        .await
        .expect("set the status");
    engine
}

fn context(engine: &SqliteEngine) -> OperationContext {
    OperationContext {
        storage: Arc::new(engine.clone()),
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(ACCOUNT),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: Default::default(),
        auth_cache: extenddb_auth::AuthCacheRegistry::empty(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

/// Each row is (TTL enabled on `ttl` before the window, request `Enabled`,
/// request `AttributeName`, the answer: `None` for a refusal as in use, else
/// the `ValidationException` text). The rows are the live answers after the
/// service's first moments of the window. A refused request leaves the TTL
/// as it was.
#[tokio::test]
async fn update_ttl_in_the_window_checks_the_state_then_refuses_a_change() {
    let rows: [(bool, bool, &str, Option<&str>); 8] = [
        (false, true, "ttl", None),
        (false, true, "other", None),
        (false, false, "ttl", Some(ALREADY_DISABLED)),
        (false, false, "other", Some(ALREADY_DISABLED)),
        (true, true, "ttl", Some(ALREADY_ENABLED)),
        (true, true, "other", Some(OTHER_ATTRIBUTE)),
        (true, false, "other", Some(OTHER_ATTRIBUTE)),
        (true, false, "ttl", None),
    ];
    for (enabled, request, attribute, answer) in rows {
        let row = format!("enabled {enabled}, request {request} {attribute}");
        let engine = engine_with_table(enabled, "DELETING").await;
        let got = extenddb_engine::handle_update_time_to_live(
            json!({"TableName": TABLE,
                   "TimeToLiveSpecification": {"Enabled": request, "AttributeName": attribute}}),
            &context(&engine),
        )
        .await;
        match (answer, got) {
            (None, Err(DynamoDbError::ResourceInUseException(m))) => assert_eq!(m, IN_USE, "{row}"),
            (Some(text), Err(DynamoDbError::ValidationException(m))) => {
                assert_eq!(m, text, "{row}");
            }
            (_, other) => panic!("{row}: {other:?}"),
        }
        let ttl = engine.describe_ttl(ACCOUNT, TABLE).await.expect("describe");
        let want = if enabled {
            TimeToLiveStatus::Enabled
        } else {
            TimeToLiveStatus::Disabled
        };
        assert_eq!(ttl.time_to_live_status, want, "{row}: the TTL changed");
    }
}

/// The same enable on a table in another status gets that status's answer,
/// never the `DELETING` refusal: the refusal keys on `DELETING` alone. ACTIVE
/// is served; a CREATING table less than 2 s old answers as a missing one.
#[tokio::test]
async fn update_ttl_in_another_status_is_not_the_deleting_refusal() {
    for status in ["ACTIVE", "CREATING"] {
        let engine = engine_with_table(false, status).await;
        let got = extenddb_engine::handle_update_time_to_live(
            json!({"TableName": TABLE,
                   "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "ttl"}}),
            &context(&engine),
        )
        .await;
        match (status, got) {
            ("ACTIVE", Ok(out)) => assert_eq!(
                out["TimeToLiveSpecification"],
                json!({"Enabled": true, "AttributeName": "ttl"})
            ),
            ("CREATING", Err(DynamoDbError::ResourceNotFoundException(_))) => {}
            (_, other) => panic!("{status}: {other:?}"),
        }
    }
}

/// Mark `TABLE`'s `DELETING` row as marked `ago` seconds back: with the
/// control-plane delay of 0 the removal is due at the mark.
async fn marked_ago(engine: &SqliteEngine, ago: u32) {
    sqlx::query(
        "UPDATE tables SET status_transition_at = \
         strftime('%Y-%m-%dT%H:%M:%fZ', 'now', ?) WHERE table_name = ?",
    )
    .bind(format!("-{ago} seconds"))
    .bind(TABLE)
    .execute(&engine.pool)
    .await
    .expect("set the mark time");
}

/// A change sent in the first moments of the window is served, as the
/// service served an enable 0.1, 0.5 and 1.0 s after `DeleteTable` (measured
/// 2026-12-31, two tables each). The TTL is then enabled, so a second enable
/// gets the state check. The same change 5 s after the mark is refused.
#[tokio::test]
async fn update_ttl_in_the_first_moments_of_the_window_is_served() {
    let send = |engine: SqliteEngine, enabled: bool| async move {
        extenddb_engine::handle_update_time_to_live(
            json!({"TableName": TABLE,
                   "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": "ttl"}}),
            &context(&engine),
        )
        .await
    };
    let engine = engine_with_table(false, "DELETING").await;
    marked_ago(&engine, 0).await;
    let out = send(engine.clone(), true)
        .await
        .expect("served at the mark");
    assert_eq!(
        out["TimeToLiveSpecification"],
        json!({"Enabled": true, "AttributeName": "ttl"})
    );
    match send(engine.clone(), true).await {
        Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, ALREADY_ENABLED),
        other => panic!("second enable: {other:?}"),
    }
    marked_ago(&engine, 5).await;
    match send(engine.clone(), false).await {
        Err(DynamoDbError::ResourceInUseException(m)) => assert_eq!(m, IN_USE),
        other => panic!("disable 5 s after the mark: {other:?}"),
    }
    let ttl = engine.describe_ttl(ACCOUNT, TABLE).await.expect("describe");
    assert_eq!(ttl.time_to_live_status, TimeToLiveStatus::Enabled);
}
