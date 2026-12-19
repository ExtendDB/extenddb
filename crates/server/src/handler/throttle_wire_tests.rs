// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The server's own throttle refusal, driven through `handle_request` against
//! an in-memory engine: the error class, the reasons field and its casing, the
//! reason text and the table ARN the body carries for each bucket that refuses,
//! and the units a write whose condition fails takes from the throttle and
//! records in the metrics.
//! Also the metrics `handle_request` records for a batch a backend throttled,
//! against the engine tests' storage double.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::HeaderMap;
use extenddb_auth::{AuthIdentity, AuthProvider};
use extenddb_core::error::{
    DynamoDbError, PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE, THROTTLING_EXCEPTION_MESSAGE,
};
use serde_json::{Value, json};

use crate::AppState;

/// Auth stub returning a fixed user identity without SigV4, so the test drives
/// the handler below the signature layer while the throttle segment, the
/// dispatch and the response building run as in production. `dev_mode` opens
/// the IAM decision for the authenticated caller.
struct StubAuth {
    account_id: String,
}

#[async_trait::async_trait]
impl AuthProvider for StubAuth {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<AuthIdentity, DynamoDbError> {
        Ok(AuthIdentity::User {
            account_id: self.account_id.clone(),
            user_name: "dev".to_owned(),
        })
    }
}

fn cache_cfg(name: &'static str) -> extenddb_cache::SwrCacheConfig {
    extenddb_cache::SwrCacheConfig {
        ttl: std::time::Duration::from_secs(60),
        soft_ttl: std::time::Duration::from_secs(30),
        negative_ttl: std::time::Duration::from_secs(5),
        max_entries: 128,
        name,
    }
}

/// An `AppState` on a fresh in-memory SQLite engine with a bootstrapped
/// catalog, the stub auth bound to the default account, throttling on, and
/// `dev_mode` on. Returns the state and the account id the stub answers with,
/// so the expected ARN can be formed.
pub(super) async fn build_state() -> (Arc<AppState>, String) {
    build_state_with(None, stub_auth).await
}

/// The stub auth provider bound to `account_id`: `build_state`'s provider,
/// and the one for a test that replaces the storage but not the auth.
pub(super) fn stub_auth(account_id: String) -> Arc<dyn AuthProvider> {
    Arc::new(StubAuth { account_id })
}

/// `build_state` with `storage`, when given, in place of the SQLite engine
/// for the table and item calls (the catalog and the authorization stores
/// stay on SQLite), and with the auth provider built by `auth` from the
/// bootstrapped default account id, for a test that needs its own provider.
pub(super) async fn build_state_with(
    storage: Option<Arc<dyn extenddb_storage::StorageEngine>>,
    auth: impl FnOnce(String) -> Arc<dyn AuthProvider>,
) -> (Arc<AppState>, String) {
    let _ = extenddb_storage::set_backend(extenddb_storage_sqlite::backend());
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 2,
    };
    let mut options = extenddb_storage::server_components::ServerComponentsOptions::default();
    options.bootstrap_if_uninitialized = true;
    let components = extenddb_storage::create_server_components(&config, "us-east-1", options)
        .await
        .expect("in-memory server components");
    let account_id = components
        .catalog_store
        .default_account_id()
        .await
        .expect("default account query")
        .expect("bootstrapped default account");

    let authz_cache = Arc::new(crate::CachedAuthzStore::pass_through(
        components.catalog_store.clone()
            as Arc<dyn extenddb_storage::authorization_store::AuthorizationStore>,
        crate::AuthzCacheConfig {
            identity_policies: cache_cfg("identity_policies"),
            group_policies: cache_cfg("group_policies"),
            boundary: cache_cfg("boundary"),
            principal_tags: cache_cfg("principal_tags"),
            resource_tags: cache_cfg("resource_tags"),
            session_data: cache_cfg("session_data"),
            max_policy_document_bytes: extenddb_core::limits::DEFAULT_MAX_POLICY_DOCUMENT_BYTES,
        },
    ));
    let engine = storage.unwrap_or_else(|| components.engine.clone());
    let table_key_info_cache = Arc::new(crate::CachedTableKeyInfoStore::pass_through(
        engine.clone(),
        cache_cfg("table_key_info"),
    ));
    let limits = Arc::new(extenddb_core::limits::LimitsConfig::default());
    let empty_paths: Arc<[Arc<std::path::PathBuf>]> = Arc::from(Vec::new());
    let throttle = Arc::new(extenddb_core::throttle::ThrottleManager::new(
        limits.per_account_max_rcu,
        limits.per_account_max_wcu,
        true,
    ));

    let state = Arc::new(AppState {
        storage: engine,
        backup_runtime: Arc::new(extenddb_engine::BackupRuntime::new(1)),
        auth: auth(account_id.clone()),
        throttle,
        limits,
        region: Arc::from("us-east-1"),
        server_addr: "localhost:0".to_owned(),
        catalog_store: Some(components.catalog_store),
        version_info: Arc::from("test"),
        metrics: Arc::new(extenddb_core::metrics::MetricsCollector::new()),
        tls_enabled: false,
        request_timeout: std::time::Duration::from_secs(30),
        dev_mode: true,
        dev_allowed_hosts: Arc::from(Vec::new()),
        import_paths: empty_paths.clone(),
        export_paths: empty_paths,
        auth_cache: extenddb_auth::AuthCacheRegistry::empty(),
        authz_cache,
        table_key_info_cache,
        config_entries: Vec::new(),
        docs_store: None,
        admission: crate::registration::Admission::default(),
    });
    (state, account_id)
}

pub(super) async fn call(state: &Arc<AppState>, operation: &str, body: Value) -> (u16, Value) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        format!("DynamoDB_20120810.{operation}")
            .parse()
            .expect("target header"),
    );
    let response = super::handle_request(
        State(state.clone()),
        "/".parse().expect("uri"),
        axum::extract::ConnectInfo(std::net::SocketAddr::from(([127, 0, 0, 1], 40000))),
        headers,
        Ok(Bytes::from(body.to_string())),
    )
    .await;
    let status = response.status().as_u16();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .expect("read body");
    let body: Value = serde_json::from_slice(&bytes).expect("json body");
    (status, body)
}

/// Create `table` with the given billing fields and wait for ACTIVE. No
/// worker runs in this test, so the CREATING to ACTIVE transition is driven
/// here.
async fn create_table(state: &Arc<AppState>, table: &str, billing: Value) {
    let mut create = json!({
        "TableName": table,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    });
    for (k, v) in billing.as_object().expect("billing object") {
        create[k] = v.clone();
    }
    let (status, body) = call(state, "CreateTable", create).await;
    assert_eq!(status, 200, "{body}");
    let describe = json!({"TableName": table});
    for _ in 0..200 {
        state
            .storage
            .process_control_plane_transitions()
            .await
            .expect("transitions");
        let (_, body) = call(state, "DescribeTable", describe.clone()).await;
        if body["Table"]["TableStatus"] == "ACTIVE" {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("table {table} did not become ACTIVE");
}

fn arn(account_id: &str, table: &str) -> String {
    format!("arn:aws:dynamodb:us-east-1:{account_id}:table/{table}")
}

fn item(size: usize) -> Value {
    json!({"pk": {"S": "k"}, "v": {"S": "x".repeat(size)}})
}

/// A 1 WCU table starts with one second of burst; writes past it are refused
/// with the provisioned class, `ThrottlingReasons` (capital T), the write
/// reason and the table ARN formed from the server region and the account.
#[tokio::test]
async fn provisioned_write_throttle_names_the_table_arn() {
    let (state, account_id) = build_state().await;
    let table = "throttled-writes";
    create_table(
        &state,
        table,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    // The manager is drained directly, far past the one second of burst,
    // rather than by many writes, so the test does not depend on timing.
    state.throttle.consume(&account_id, table, 0.0, 1.0e9);
    let (status, body) = call(
        &state,
        "PutItem",
        json!({"TableName": table, "Item": item(16)}),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body,
        json!({
            "__type": "com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException",
            "message": PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
            "ThrottlingReasons": [{
                "reason": "TableWriteProvisionedThroughputExceeded",
                "resource": arn(&account_id, table),
            }],
        })
    );
}

/// A read refusal names the read reason.
#[tokio::test]
async fn provisioned_read_throttle_names_the_read_reason() {
    let (state, account_id) = build_state().await;
    let table = "throttled-reads";
    create_table(
        &state,
        table,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    state.throttle.consume(&account_id, table, 1.0e9, 0.0);
    let (status, body) = call(
        &state,
        "GetItem",
        json!({"TableName": table, "Key": {"pk": {"S": "k"}}}),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["__type"],
        "com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException"
    );
    assert_eq!(
        body["ThrottlingReasons"],
        json!([{
            "reason": "TableReadProvisionedThroughputExceeded",
            "resource": arn(&account_id, table),
        }])
    );
}

/// A hot key on an on-demand table: the write and the read both carry
/// `throttlingReasons` (lower t) in the availability namespace, naming the
/// key range, as the service's GetItem refusals do (measured 2026-12-05).
#[tokio::test]
async fn on_demand_hot_key_names_the_key_range_on_a_write_and_a_read() {
    let (state, account_id) = build_state().await;
    let table = "hot-key";
    create_table(&state, table, json!({"BillingMode": "PAY_PER_REQUEST"})).await;
    // Drain the partition bucket for key "k" in both directions and leave
    // the table bucket full: the drain runs while the table is not
    // registered, and the request registers it again from DescribeTable, as
    // after a restart.
    state.throttle.remove_table(&account_id, table);
    state
        .throttle
        .consume_with_partition(&account_id, table, 1.0e9, 1.0e9, Some("k"));
    for (operation, request, reason) in [
        (
            "PutItem",
            json!({"TableName": table, "Item": item(16)}),
            "TableWriteKeyRangeThroughputExceeded",
        ),
        (
            "GetItem",
            json!({"TableName": table, "Key": {"pk": {"S": "k"}}}),
            "TableReadKeyRangeThroughputExceeded",
        ),
    ] {
        let (status, body) = call(&state, operation, request).await;
        assert_eq!(status, 400, "{operation}: {body}");
        assert_eq!(
            body,
            json!({
                "__type": "com.amazon.coral.availability#ThrottlingException",
                "message": THROTTLING_EXCEPTION_MESSAGE,
                "throttlingReasons": [{
                    "reason": reason,
                    "resource": arn(&account_id, table),
                }],
            }),
            "{operation}"
        );
    }
}

/// `OnDemandThroughput` caps are stored and described but not enforced, as
/// on main: a table capped at one read and one write unit serves reads and
/// writes past its caps on both registration paths (the CreateTable answer,
/// and DescribeTable after the buckets are gone, as after a restart).
#[tokio::test]
async fn on_demand_caps_are_not_enforced() {
    let (state, account_id) = build_state().await;
    let table = "capped";
    create_table(
        &state,
        table,
        json!({
            "BillingMode": "PAY_PER_REQUEST",
            "OnDemandThroughput": {"MaxReadRequestUnits": 1, "MaxWriteRequestUnits": 1},
        }),
    )
    .await;
    for lazy in [false, true] {
        if lazy {
            state.throttle.remove_table(&account_id, table);
        }
        // Each write costs 2 units and each read 1, so caps of one unit
        // would refuse the second write and the third read.
        for _ in 0..4 {
            for (operation, request) in [
                ("PutItem", json!({"TableName": table, "Item": item(2000)})),
                (
                    "GetItem",
                    json!({"TableName": table, "Key": {"pk": {"S": "k"}}, "ConsistentRead": true}),
                ),
            ] {
                let (status, body) = call(&state, operation, request).await;
                assert_eq!(status, 200, "{operation} lazy={lazy}: {body}");
            }
        }
    }
}

/// The account bucket can refuse a request whose table the engine has never
/// seen. A `TableName` that is the ARN of a table in this account and Region
/// names that table in the reasons list.
#[tokio::test]
async fn account_throttle_reason_names_the_table_of_an_arn() {
    let (state, account_id) = build_state().await;
    // Drain the account aggregate (its limits are the per-account maxima).
    state.throttle.consume(&account_id, "any", 1.0e9, 1.0e9);
    let (status, body) = call(
        &state,
        "GetItem",
        json!({"TableName": arn(&account_id, "absent"), "Key": {"pk": {"S": "k"}}}),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["__type"],
        "com.amazonaws.dynamodb.v20120810#RequestLimitExceeded"
    );
    assert_eq!(
        body["ThrottlingReasons"],
        json!([{"reason": "TableReadAccountLimitExceeded", "resource": arn(&account_id, "absent")}])
    );
}

/// A `TableName` outside the table name rules is not throttled: with the
/// account bucket drained, the server answers it as it did with capacity
/// left, and with no reasons list. The service refuses such a name before
/// any throttle (measured 2026-11-25 with GetItem and PutItem, twice each).
#[tokio::test]
async fn names_outside_the_table_name_rules_are_not_throttled() {
    let (state, account_id) = build_state().await;
    let long = "a".repeat(256);
    let other_region = format!("arn:aws:dynamodb:eu-west-1:{account_id}:table/absent");
    let mut requests = Vec::new();
    for name in ["ab", "", long.as_str(), other_region.as_str()] {
        requests.push((
            "GetItem",
            json!({"TableName": name, "Key": {"pk": {"S": "k"}}}),
        ));
        requests.push(("PutItem", json!({"TableName": name, "Item": item(16)})));
    }
    let mut with_capacity = Vec::new();
    for (operation, request) in &requests {
        with_capacity.push(call(&state, operation, request.clone()).await);
    }
    state.throttle.consume(&account_id, "any", 1.0e9, 1.0e9);
    for ((operation, request), before) in requests.iter().zip(&with_capacity) {
        let drained = call(&state, operation, request.clone()).await;
        assert_eq!(&drained, before, "{operation} {request}");
        assert_eq!(drained.0, 400, "{operation} {request}");
    }
}

/// The `ConsumedWriteCapacityUnits` that `operation` recorded on `table`.
fn write_units(state: &AppState, table: &str, operation: &str) -> f64 {
    use extenddb_core::metrics::{Dimension, MetricName, MetricsQuery, TimeWindow};
    let operation = Dimension::Operation(operation.to_owned());
    state
        .metrics
        .query(&MetricsQuery {
            table_name: Some(table.to_owned()),
            metric: Some(MetricName::ConsumedWriteCapacityUnits),
            window: Some(TimeWindow::AllTime),
            ..Default::default()
        })
        .iter()
        .filter(|snapshot| snapshot.dimensions.contains(&operation))
        .map(|snapshot| snapshot.sum)
        .sum()
}

/// A write whose condition fails counts the write units of the stored item
/// the condition was checked on, or 1 for a key with no item, whatever item
/// the write would store, in `ConsumedWriteCapacityUnits` and in the write
/// throttle. It counts the same under `ReturnConsumedCapacity` `TOTAL`, whose
/// answer carries no `ConsumedCapacity`. Measured on `DynamoDB` in us-east-1
/// on 2026-12-19. A fresh bucket of the table's one write unit holds 1 unit,
/// so the next write after a failed write of 2 or 3 units is refused, and the
/// second write after one of 1 unit.
#[tokio::test]
async fn a_failed_condition_takes_the_units_of_the_stored_item() {
    let (state, account_id) = build_state().await;
    let table = "failed-conditions";
    create_table(
        &state,
        table,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}),
    )
    .await;
    let stored = "s".repeat(1511);
    let missing = "m".repeat(1511);
    // 1,513 bytes, smaller than the 3,000 bytes that `put` and `set` store.
    let small = "t".repeat(1511);
    // 3,000 bytes with the attribute names.
    let large = |key: &str| json!({"pk": {"S": key}, "d": {"S": "x".repeat(1486)}});
    // One BatchWriteItem stores both items. It has no top-level `TableName`, so
    // the throttle does not check it or take units for it. After a PutItem of
    // the large item, a second PutItem would be refused.
    let puts = [large(&stored), json!({"pk": {"S": small}})]
        .map(|item| json!({"PutRequest": {"Item": item}}));
    let batch = json!({"RequestItems": {table: puts}});
    let (status, body) = call(&state, "BatchWriteItem", batch).await;
    assert_eq!(status, 200, "{body}");
    let on_stored = "attribute_not_exists(pk)";
    let on_missing = "attribute_exists(pk)";
    let put = |key: &str, condition: &str| {
        json!({"TableName": table, "Item": large(key),
               "ConditionExpression": condition})
    };
    let set = |key: &str, condition: &str| {
        json!({"TableName": table, "Key": {"pk": {"S": key}}, "UpdateExpression": "SET d = :v",
               "ExpressionAttributeValues": {":v": {"S": "x".repeat(1486)}},
               "ConditionExpression": condition})
    };
    // (operation, request, units, answers before the throttle refuses)
    let rows = [
        ("PutItem", put(&small, on_stored), 2.0, 1),
        ("UpdateItem", set(&small, on_stored), 2.0, 1),
        (
            "DeleteItem",
            json!({"TableName": table, "Key": {"pk": {"S": stored}},
                   "ConditionExpression": on_stored}),
            3.0,
            1,
        ),
        (
            "DeleteItem",
            json!({"TableName": table, "Key": {"pk": {"S": stored}},
                   "ConditionExpression": on_stored, "ReturnConsumedCapacity": "TOTAL"}),
            3.0,
            1,
        ),
        (
            "DeleteItem",
            json!({"TableName": table, "Key": {"pk": {"S": missing}},
                   "ConditionExpression": on_missing}),
            1.0,
            2,
        ),
        (
            "PutItem",
            json!({"TableName": table, "Item": {"pk": {"S": stored}, "n": {"S": "1"}},
                   "ConditionExpression": on_stored}),
            3.0,
            1,
        ),
        ("PutItem", put(&missing, on_missing), 1.0, 2),
        (
            "UpdateItem",
            json!({"TableName": table, "Key": {"pk": {"S": stored}},
                   "UpdateExpression": "REMOVE d", "ConditionExpression": on_stored}),
            3.0,
            1,
        ),
        ("UpdateItem", set(&missing, on_missing), 1.0, 2),
    ];
    let failed = "com.amazonaws.dynamodb.v20120810#ConditionalCheckFailedException";
    let refused = "com.amazonaws.dynamodb.v20120810#ProvisionedThroughputExceededException";
    let answer = json!({"__type": failed, "message": "The conditional request failed"});
    let (mut got, mut want) = (Vec::new(), Vec::new());
    for (operation, request, units, served) in &rows {
        // The next request registers the table again with a fresh bucket.
        state.throttle.remove_table(&account_id, table);
        let before = write_units(&state, table, operation);
        let (status, body) = call(&state, operation, request.clone()).await;
        let first = (status, body, write_units(&state, table, operation) - before);
        let mut next = Vec::new();
        for _ in 0..2 {
            let (_, body) = call(&state, operation, request.clone()).await;
            next.push(body["__type"].as_str().unwrap_or_default().to_owned());
        }
        got.push((*operation, first, next));
        let next = (1..3).map(|i| if i < *served { failed } else { refused });
        let next = next.map(str::to_owned).collect::<Vec<_>>();
        want.push((*operation, (400_u16, answer.clone(), *units), next));
    }
    assert_eq!(got, want);
}

/// With capacity available the same requests succeed, so the refusals above
/// come from the throttle segment and not from the request shape.
#[tokio::test]
async fn requests_with_capacity_are_served() {
    let (state, _) = build_state().await;
    let table = "served";
    create_table(
        &state,
        table,
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
    )
    .await;
    let (status, body) = call(
        &state,
        "PutItem",
        json!({"TableName": table, "Item": item(16)}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    let (status, body) = call(
        &state,
        "GetItem",
        json!({"TableName": table, "Key": {"pk": {"S": "k"}}}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["Item"]["pk"], json!({"S": "k"}));
}

#[path = "../../../engine/tests/batch_partial/failing_store.rs"]
#[allow(dead_code)]
mod failing_store;

/// The metrics of a batch a backend throttled, read from the collector after
/// `handle_request`. On a 200, the batch's throttle events in one data point
/// per table, and no `ThrottledRequests`: one write event per throttled
/// request, and on a read one event per started 16 throttled keys of the
/// table (the engine's `read_throttle_events`), whatever reason the throttle
/// names. When every entry was throttled, the same events,
/// `ThrottledRequests` and no `UserErrors`; the `ThrottledRequests` point
/// carries the table when the batch names one table, and no table when it
/// names two (measured 2026-12-05 on BatchGetItem). A batch that answers
/// another error keeps the dimensions it had: a `BatchWriteItem` with one
/// throttled and one conflicted request answers 503, counts in
/// `SystemErrors` with no table and records no throttle point. Each row: the
/// operation, the reason the backend's throttle names, the request, the
/// status, and the (sum, data points) expected for each metric,
/// `ThrottledRequests` and `SystemErrors` both for every table and for
/// table TTT.
#[tokio::test]
async fn a_batch_a_backend_throttled_records_the_throttle_metrics() {
    use extenddb_core::metrics::MetricName;
    let puts = |pks: &[&str]| -> Value {
        pks.iter()
            .map(|pk| json!({"PutRequest": {"Item": {"pk": {"S": pk}}}}))
            .collect()
    };
    let keys = |pks: &[&str]| -> Value { pks.iter().map(|pk| json!({"pk": {"S": pk}})).collect() };
    let table = "TableReadProvisionedThroughputExceeded";
    let key_range = "TableReadKeyRangeThroughputExceeded";
    let z: (f64, u64) = (0.0, 0);
    let rows = [
        (
            "BatchGetItem",
            table,
            json!({"RequestItems": {"TTT": {"Keys": keys(&["k1", "k2", "k3"])}}}),
            200,
            [(1.0, 1), z, z, z, z, z, z],
        ),
        (
            "BatchGetItem",
            key_range,
            json!({"RequestItems": {"TTT": {"Keys": keys(&["k1", "k2", "k3"])}}}),
            200,
            [(1.0, 1), z, z, z, z, z, z],
        ),
        (
            "BatchWriteItem",
            table,
            json!({"RequestItems": {"TTT": puts(&["p1", "k2"])}}),
            200,
            [z, (1.0, 1), z, z, z, z, z],
        ),
        (
            "BatchGetItem",
            table,
            json!({"RequestItems": {"TTT": {"Keys": keys(&["k2", "k3"])}}}),
            400,
            [(1.0, 1), z, (1.0, 1), (1.0, 1), z, z, z],
        ),
        (
            "BatchGetItem",
            key_range,
            json!({"RequestItems": {"TTT": {"Keys": keys(&["k2", "k3"])}}}),
            400,
            [(1.0, 1), z, (1.0, 1), (1.0, 1), z, z, z],
        ),
        (
            "BatchGetItem",
            table,
            json!({"RequestItems": {
                "TTT": {"Keys": keys(&["k2"])},
                "UUU": {"Keys": keys(&["k3"])}
            }}),
            400,
            [(2.0, 2), z, (1.0, 1), z, z, z, z],
        ),
        (
            "BatchWriteItem",
            table,
            json!({"RequestItems": {"TTT": puts(&["k2", "k3"])}}),
            400,
            [z, (2.0, 1), (1.0, 1), (1.0, 1), z, z, z],
        ),
        (
            "BatchWriteItem",
            table,
            json!({"RequestItems": {"TTT": puts(&["k2", "c1"])}}),
            503,
            [z, z, z, z, z, (1.0, 1), z],
        ),
    ];
    for (operation, reason, request, status, expected) in rows {
        let store = failing_store::FailingStore::new(failing_store::throttle_error(reason))
            .with_items(&["k1", "k2", "k3"])
            .failing_on(&["k2", "k3"])
            .failing_storage(
                "c1",
                extenddb_storage::error::StorageError::TransactionConflict("held".to_owned()),
            );
        let (state, account_id) = build_state_with(Some(Arc::new(store)), stub_auth).await;
        let (got, body) = call(&state, operation, request).await;
        assert_eq!(got, status, "{operation}: {body}");
        for ((metric, table), want) in [
            (MetricName::ReadThrottleEvents, None),
            (MetricName::WriteThrottleEvents, None),
            (MetricName::ThrottledRequests, None),
            (MetricName::ThrottledRequests, Some("TTT")),
            (MetricName::UserErrors, None),
            (MetricName::SystemErrors, None),
            (MetricName::SystemErrors, Some("TTT")),
        ]
        .into_iter()
        .zip(expected)
        {
            let got = crate::throttle_helpers::points(&state.metrics, &account_id, metric, table);
            assert_eq!(
                got, want,
                "{operation} {reason} {status}: {metric:?} {table:?}"
            );
        }
    }
}
