// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A storage backend that cannot be reached answers the control plane with a
//! 503 ServiceUnavailable, the answer the service documents for a temporary
//! failure, and an `Internal` fault keeps the 500. The storage double fails
//! every table call with the chosen storage error. The backends report a
//! fault after a write as `Internal` (`written`); the MongoDB, SQLite and
//! Cassandra crates pin that for UpdateTable in their own tests.

// Only the table calls of the shared double are used here.
#[allow(dead_code)]
#[path = "batch_partial/failing_store.rs"]
mod failing_store;

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::{Value, json};

use extenddb_auth::AuthCacheRegistry;
use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_engine::{
    BackupRuntime, OperationContext, handle_delete_table, handle_describe_table,
    handle_update_table,
};
use extenddb_storage::error::StorageError;

use failing_store::*;

/// Builds the storage error the double's table calls give.
type Fault = fn() -> StorageError;

fn ctx(fault: Fault) -> OperationContext {
    let store =
        FailingStore::new(DynamoDbError::InternalServerError(String::new())).table_fault(fault);
    OperationContext {
        storage: Arc::new(store),
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from(REGION),
        account_id: Arc::from(ACCOUNT),
        import_paths: Arc::from(Vec::<Arc<PathBuf>>::new()),
        export_paths: Arc::from(Vec::<Arc<PathBuf>>::new()),
        authorized_key_info: Default::default(),
        auth_cache: AuthCacheRegistry::empty(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

/// The faults that clear on retry, each by name.
fn retryable() -> [(&'static str, Fault); 3] {
    [
        ("Transient", || {
            StorageError::Transient("server selection timeout".to_owned())
        }),
        ("Connection", || {
            StorageError::Connection("connection refused".to_owned())
        }),
        ("SnapshotExpired", || {
            StorageError::SnapshotExpired("snapshot too old".to_owned())
        }),
    ]
}

/// Each request shape and the handler that serves it. The UpdateTable to on
/// demand reads the table first; the deletion protection change goes to the
/// backend's update first.
async fn answers(fault: Fault) -> Vec<(&'static str, DynamoDbError)> {
    let ctx = ctx(fault);
    let table = || json!({"TableName": "TTT"});
    let mut on_demand = table();
    on_demand["BillingMode"] = Value::from("PAY_PER_REQUEST");
    let mut protect = table();
    protect["DeletionProtectionEnabled"] = Value::from(true);
    let mut out = Vec::new();
    for (name, result) in [
        ("DescribeTable", handle_describe_table(table(), &ctx).await),
        ("DeleteTable", handle_delete_table(table(), &ctx).await),
        (
            "UpdateTable to on demand",
            handle_update_table(on_demand, &ctx).await,
        ),
        (
            "UpdateTable deletion protection",
            handle_update_table(protect, &ctx).await,
        ),
    ] {
        match result {
            Err(e) => out.push((name, e)),
            Ok(body) => panic!("{name} answered {body}"),
        }
    }
    out
}

#[tokio::test]
async fn a_fault_that_clears_on_retry_answers_service_unavailable() {
    for (fault_name, fault) in retryable() {
        for (name, err) in answers(fault).await {
            assert!(
                matches!(&err, DynamoDbError::ServiceUnavailable(m) if m == "Service is temporarily unavailable"),
                "{name} with {fault_name} answered {err:?}"
            );
        }
    }
}

/// A backend reports a fault that can follow a change that applied as
/// `Internal`, and every shape keeps the 500.
#[tokio::test]
async fn an_internal_fault_answers_internal_server_error() {
    for (name, err) in answers(|| StorageError::Internal("disk on fire".to_owned())).await {
        assert!(
            matches!(err, DynamoDbError::InternalServerError(_)),
            "{name} answered {err:?}"
        );
    }
}
