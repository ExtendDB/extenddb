// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Two servers on one SQLite catalog, each with its own key-info cache. One
//! fills its cache with an index read, the other deletes the table and
//! creates it again, then the first reads the index.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use extenddb_core::error::DynamoDbError;
use extenddb_storage::CatalogStore;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::{AppState, CachedAuthzStore, CachedTableKeyInfoStore};

const TABLE: &str = "tbl";

struct Caller(String);

#[async_trait::async_trait]
impl extenddb_auth::AuthProvider for Caller {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<extenddb_auth::AuthIdentity, DynamoDbError> {
        Ok(extenddb_auth::AuthIdentity::User {
            account_id: self.0.clone(),
            user_name: "dev".to_owned(),
        })
    }
}

/// A server on `storage` and `catalog`, with a key-info cache of its own,
/// whose caller is the user `dev`.
fn server(
    storage: &Arc<dyn extenddb_storage::StorageEngine>,
    catalog: &Arc<dyn CatalogStore>,
    account_id: &str,
    dev_mode: bool,
) -> Arc<AppState> {
    let table_key_info_cache = Arc::new(CachedTableKeyInfoStore::new(
        storage.clone(),
        extenddb_cache::SwrCacheConfig {
            name: "table_key_info",
            ..extenddb_cache::SwrCacheConfig::default()
        },
    ));
    let authz: Arc<dyn extenddb_storage::authorization_store::AuthorizationStore> = catalog.clone();
    Arc::new(AppState {
        storage: storage.clone(),
        backup_runtime: Arc::new(extenddb_engine::BackupRuntime::new(1)),
        auth: Arc::new(Caller(account_id.to_owned())),
        limits: Arc::default(),
        region: Arc::from("us-east-1"),
        server_addr: "localhost:8000".to_owned(),
        catalog_store: Some(catalog.clone()),
        version_info: Arc::from("test"),
        metrics: Arc::default(),
        tls_enabled: false,
        request_timeout: Duration::from_secs(30),
        dev_mode,
        dev_allowed_hosts: Arc::from(Vec::new()),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        throttle: Arc::default(),
        auth_cache: extenddb_auth::AuthCacheRegistry::empty()
            .with_table_key_info_invalidator(table_key_info_cache.clone()),
        authz_cache: Arc::new(CachedAuthzStore::pass_through(authz, Default::default())),
        table_key_info_cache,
        config_entries: Vec::new(),
        docs_store: None,
        request_observer: None,
        admission: crate::registration::Admission::default(),
    })
}

/// Two developer-mode servers on one in-memory catalog.
async fn two_servers() -> (Arc<AppState>, Arc<AppState>, Arc<dyn CatalogStore>) {
    let (a, b, catalog, _) = servers(true).await;
    (a, b, catalog)
}

/// Server `a` with `dev_mode`, developer-mode server `b` on the same
/// in-memory catalog, the catalog, and the account.
pub(crate) async fn servers(
    dev_mode: bool,
) -> (Arc<AppState>, Arc<AppState>, Arc<dyn CatalogStore>, String) {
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
    let catalog = components.catalog_store;
    catalog
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .expect("the delay is set");
    let account_id = catalog
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    let a = server(&components.engine, &catalog, &account_id, dev_mode);
    let b = server(&components.engine, &catalog, &account_id, true);
    (a, b, catalog, account_id)
}

/// `operation` with `body` on `state`: the status and the response body.
pub(crate) async fn call(
    state: &Arc<AppState>,
    operation: &str,
    body: &Value,
) -> (StatusCode, Value) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        HeaderValue::from_str(&format!("DynamoDB_20120810.{operation}")).unwrap(),
    );
    let response = crate::handler::handle_request(
        State(state.clone()),
        Uri::from_static("/"),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        headers,
        Ok(Bytes::from(body.to_string())),
    )
    .await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn create(state: &Arc<AppState>, with_gsi: bool) {
    let mut body = json!({
        "TableName": TABLE,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    });
    if with_gsi {
        body["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .push(json!({"AttributeName": "g", "AttributeType": "S"}));
        body["GlobalSecondaryIndexes"] = json!([{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]);
    }
    let (status, answer) = call(state, "CreateTable", &body).await;
    assert_eq!(status, StatusCode::OK, "CreateTable: {answer}");
}

async fn delete(state: &Arc<AppState>) {
    let (status, answer) = call(state, "DeleteTable", &json!({"TableName": TABLE})).await;
    assert_eq!(status, StatusCode::OK, "DeleteTable: {answer}");
}

fn query() -> Value {
    json!({
        "TableName": TABLE,
        "IndexName": "gsi1",
        "KeyConditionExpression": "g = :g",
        "ExpressionAttributeValues": {":g": {"S": "x"}}
    })
}

fn scan() -> Value {
    json!({"TableName": TABLE, "IndexName": "gsi1"})
}

fn select() -> Value {
    json!({"Statement": "SELECT * FROM \"tbl\".\"gsi1\" WHERE g = 'x'"})
}

/// The index reads, each run on servers of its own.
fn reads() -> [(&'static str, Value); 3] {
    [
        ("Query", query()),
        ("Scan", scan()),
        ("ExecuteStatement", select()),
    ]
}

/// Server `a`, whose cache holds the key info of the table with `gsi1`, and
/// server `b`, which has the table: deleted, then created again with `gsi1`
/// when `again` is `Some(true)`, without it for `Some(false)`.
async fn behind(again: Option<bool>, delay: &str) -> Arc<AppState> {
    let (a, b, catalog) = two_servers().await;
    create(&b, true).await;
    let (status, answer) = call(&a, "Query", &query()).await;
    assert_eq!(status, StatusCode::OK, "Query before: {answer}");
    delete(&b).await;
    catalog
        .set_setting("control_plane_delay_seconds", delay)
        .await
        .expect("the delay is set");
    if let Some(with_gsi) = again {
        create(&b, with_gsi).await;
    }
    a
}

fn assert_not_found(status: StatusCode, answer: &Value, operation: &str) {
    assert_eq!(status, StatusCode::BAD_REQUEST, "{operation}: {answer}");
    assert_eq!(
        error_type(answer),
        "ResourceNotFoundException",
        "{operation}: {answer}"
    );
}

pub(crate) fn error_type(answer: &Value) -> &str {
    answer["__type"]
        .as_str()
        .and_then(|t| t.rsplit('#').next())
        .unwrap_or_default()
}

#[tokio::test]
async fn an_index_read_with_cached_key_info_of_a_replaced_table_serves_the_new_index() {
    for (operation, body) in reads() {
        let a = behind(Some(true), "0").await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_eq!(status, StatusCode::OK, "{operation}: {answer}");
    }
}

#[tokio::test]
async fn an_index_read_with_cached_key_info_of_a_table_replaced_without_it_is_refused() {
    for (operation, body) in reads() {
        let a = behind(Some(false), "0").await;
        let message = match operation {
            "ExecuteStatement" => "The table does not have the specified index",
            _ => "The table does not have the specified index: gsi1",
        };
        let (status, answer) = call(&a, operation, &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{operation}: {answer}");
        assert_eq!(
            error_type(&answer),
            "ValidationException",
            "{operation}: {answer}"
        );
        assert_eq!(answer["message"], message, "{operation}: {answer}");
    }
}

#[tokio::test]
async fn an_index_read_with_cached_key_info_of_a_table_created_again_and_creating_is_not_found() {
    for (operation, body) in reads() {
        let a = behind(Some(true), "600").await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_not_found(status, &answer, operation);
    }
}

#[tokio::test]
async fn an_index_read_with_cached_key_info_of_a_deleted_table_is_not_found() {
    for (operation, body) in reads() {
        let a = behind(None, "0").await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_not_found(status, &answer, operation);
    }
}

/// Outside developer mode the second run is authorized for the new table: a
/// policy that needs `dynamodb:LeadingKeys` allows the read of `gsi1` on the
/// new table, as it does on a server whose cache holds the new key info.
#[tokio::test]
async fn an_index_read_with_cached_key_info_of_a_replaced_table_is_authorized_for_the_new_table() {
    let policy = json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["dynamodb:Query", "dynamodb:Scan", "dynamodb:PartiQLSelect"],
                "Resource": "*",
                "Condition": {"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["x"]}}
            },
            {
                "Effect": "Deny",
                "Action": ["dynamodb:Query", "dynamodb:PartiQLSelect"],
                "Resource": "*",
                "Condition": {"Null": {"dynamodb:LeadingKeys": "true"}}
            }
        ]
    });
    for (operation, body) in [("Query", query()), ("ExecuteStatement", select())] {
        let (a, b, catalog, account_id) = servers(false).await;
        catalog
            .create_user(&account_id, "dev", None)
            .await
            .expect("the user is created");
        catalog
            .put_policy(&account_id, "user", "dev", "reads", &policy)
            .await
            .expect("the policy is put");
        create(&b, true).await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_eq!(status, StatusCode::OK, "{operation} before: {answer}");
        delete(&b).await;
        create(&b, true).await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_eq!(status, StatusCode::OK, "{operation}: {answer}");
    }
}

async fn create_with_gsi_keys(state: &Arc<AppState>, hash: &str, range: &str) {
    let body = json!({
        "TableName": TABLE,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "h", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi1",
            "KeySchema": [
                {"AttributeName": hash, "KeyType": "HASH"},
                {"AttributeName": range, "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    });
    let (status, answer) = call(state, "CreateTable", &body).await;
    assert_eq!(status, StatusCode::OK, "CreateTable: {answer}");
}

/// The second run is refused when the new table's key schema makes a
/// `dynamodb:LeadingKeys` policy deny the read that the old key info allowed.
#[tokio::test]
async fn a_replaced_table_whose_leading_key_denies_the_read_refuses_the_second_run() {
    let policy = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["dynamodb:Query", "dynamodb:PartiQLSelect"],
            "Resource": "*",
            "Condition": {"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["x"]}}
        }]
    });
    let reads = [
        (
            "Query",
            json!({
                "TableName": TABLE,
                "IndexName": "gsi1",
                "KeyConditionExpression": "g = :g AND h = :h",
                "ExpressionAttributeValues": {":g": {"S": "x"}, ":h": {"S": "y"}}
            }),
        ),
        (
            "ExecuteStatement",
            json!({"Statement": "SELECT * FROM \"tbl\".\"gsi1\" WHERE g = 'x' AND h = 'y'"}),
        ),
    ];
    for (operation, body) in reads {
        let (a, b, catalog, account_id) = servers(false).await;
        catalog
            .create_user(&account_id, "dev", None)
            .await
            .expect("the user is created");
        catalog
            .put_policy(&account_id, "user", "dev", "reads", &policy)
            .await
            .expect("the policy is put");
        create_with_gsi_keys(&b, "g", "h").await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_eq!(status, StatusCode::OK, "{operation} before: {answer}");
        delete(&b).await;
        create_with_gsi_keys(&b, "h", "g").await;
        let (status, answer) = call(&a, operation, &body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{operation}: {answer}");
        assert_eq!(
            error_type(&answer),
            "AccessDeniedException",
            "{operation}: {answer}"
        );
    }
}
