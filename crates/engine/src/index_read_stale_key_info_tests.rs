// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Query, Scan and the PartiQL index reads with key info older than the
//! table, against the SQLite backend in process. The key info is put in the
//! request's authorized snapshot, as authorization or the key-info cache
//! leaves it for a request racing a `DeleteTable`.
//!
//! Amazon DynamoDB answers a Query or Scan of a deleted table with
//! `ResourceNotFoundException` "Requested resource not found", for an index
//! the table had and for any other name. It serves the index of a `DELETING`
//! table and answers `ValidationException` "The table does not have the
//! specified index: nosuch" for an unknown name there. A table created again
//! under the name answers `ResourceNotFoundException` for both names while it
//! is `CREATING`. Once it is `ACTIVE` it serves `gsi1` when it has it and
//! answers `ValidationException` "The table does not have the specified
//! index: gsi1" when it does not (us-east-1, 2026-12-05 and 2026-12-09).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::TableKeyInfo;
use extenddb_storage::StorageEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage::server_components::ServerComponentsOptions;
use futures::future::BoxFuture;
use serde_json::{Value, json};

use crate::{OperationContext, dispatch};

mod data_read_miss;
mod legacy_update;

use data_read_miss::DataReadMiss;

const TABLE: &str = "tbl";

async fn engine(delay: &str) -> (Arc<dyn StorageEngine>, String) {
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
        .set_setting("control_plane_delay_seconds", delay)
        .await
        .expect("the delay is set");
    let account_id = settings
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    (components.engine, account_id)
}

async fn context(delay: &str) -> OperationContext {
    let (engine, account_id) = engine(delay).await;
    crate::test_context::context_on(engine, &account_id)
}

/// Counts the key-info cache invalidations of `TABLE`.
#[derive(Default)]
struct Invalidations(AtomicUsize);

impl extenddb_auth::TableKeyInfoCacheInvalidator for Invalidations {
    fn invalidate<'a>(&'a self, _account_id: &'a str, table_name: &'a str) -> BoxFuture<'a, ()> {
        if table_name == TABLE {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        Box::pin(async {})
    }

    fn invalidate_all(&self) {}
}

/// A context on [`DataReadMiss`] over SQLite once `TABLE` exists and its key
/// info is in the snapshot, a counter of the cache invalidations made after
/// that, and the double.
async fn on_double() -> (OperationContext, Arc<Invalidations>, Arc<DataReadMiss>) {
    let (inner, account_id) = engine("0").await;
    let storage = DataReadMiss::new(inner);
    let mut ctx = crate::test_context::context_on(storage.clone(), &account_id);
    let invalidations = Arc::new(Invalidations::default());
    ctx.auth_cache = extenddb_auth::AuthCacheRegistry::default()
        .with_table_key_info_invalidator(invalidations.clone());
    create(&ctx).await;
    let held = key_info(&ctx).await;
    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(held));
    invalidations.0.store(0, Ordering::SeqCst);
    (ctx, invalidations, storage)
}

async fn call(
    ctx: &OperationContext,
    operation: &str,
    body: Value,
) -> Result<Value, DynamoDbError> {
    dispatch(operation, body, ctx, "127.0.0.1:8000")
        .await
        .map(|result| result.body)
}

async fn create(ctx: &OperationContext) {
    call(
        ctx,
        "CreateTable",
        json!({
            "TableName": TABLE,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await
    .expect("CreateTable");
}

async fn key_info(ctx: &OperationContext) -> TableKeyInfo {
    ctx.storage
        .table_key_info(&ctx.account_id, TABLE)
        .await
        .expect("key info")
}

async fn delete(ctx: &OperationContext) {
    call(ctx, "DeleteTable", json!({"TableName": TABLE}))
        .await
        .expect("DeleteTable");
}

async fn query(ctx: &OperationContext, index: &str) -> Result<Value, DynamoDbError> {
    call(
        ctx,
        "Query",
        json!({
            "TableName": TABLE,
            "IndexName": index,
            "KeyConditionExpression": "g = :g",
            "ExpressionAttributeValues": {":g": {"S": "x"}}
        }),
    )
    .await
}

async fn scan(ctx: &OperationContext, index: &str) -> Result<Value, DynamoDbError> {
    call(
        ctx,
        "Scan",
        json!({"TableName": TABLE, "IndexName": index, "Limit": 1}),
    )
    .await
}

fn assert_not_found(answer: Result<Value, DynamoDbError>, what: &str) {
    match answer {
        Err(DynamoDbError::ResourceNotFoundException(msg)) => {
            assert_eq!(msg, "Requested resource not found", "{what}");
        }
        other => panic!("{what}: expected ResourceNotFoundException, got {other:?}"),
    }
}

fn assert_no_such_index(answer: Result<Value, DynamoDbError>, what: &str) {
    match answer {
        Err(DynamoDbError::ValidationException(msg)) => assert_eq!(
            msg, "The table does not have the specified index: nosuch",
            "{what}"
        ),
        other => panic!("{what}: expected ValidationException, got {other:?}"),
    }
}

/// A Query or Scan of the empty index: 200 with no items.
fn assert_empty(answer: Result<Value, DynamoDbError>, what: &str) {
    let body = answer.unwrap_or_else(|e| panic!("{what}: expected 200, got {e:?}"));
    assert_eq!(body["Count"], 0, "{what}: {body}");
    assert_eq!(body["Items"], json!([]), "{what}: {body}");
}

/// Key info read before a `DeleteTable` names a table that is gone.
#[tokio::test]
async fn an_index_read_of_a_deleted_table_is_not_found() {
    let mut ctx = context("0").await;
    create(&ctx).await;
    let old = key_info(&ctx).await;
    delete(&ctx).await;
    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(old));
    for index in ["gsi1", "nosuch"] {
        assert_not_found(query(&ctx, index).await, &format!("Query {index}"));
        assert_not_found(scan(&ctx, index).await, &format!("Scan {index}"));
    }
}

/// Key info read before a `DeleteTable` and a `CreateTable` of the same name
/// names the old table id. The engine answers as for a missing table, and the
/// server runs the request once more with a new read of the table (see the
/// server's `index_read_rerun`). The new table answers a request that reads
/// its own key info.
#[tokio::test]
async fn an_index_read_by_the_id_of_a_replaced_table_is_not_found() {
    let mut ctx = context("0").await;
    create(&ctx).await;
    let old = key_info(&ctx).await;
    delete(&ctx).await;
    create(&ctx).await;
    assert_ne!(key_info(&ctx).await.table_id, old.table_id);

    assert_empty(query(&ctx, "gsi1").await, "Query gsi1, new table");
    assert_empty(scan(&ctx, "gsi1").await, "Scan gsi1, new table");
    assert_no_such_index(query(&ctx, "nosuch").await, "Query nosuch, new table");
    assert_no_such_index(scan(&ctx, "nosuch").await, "Scan nosuch, new table");

    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(old));
    for index in ["gsi1", "nosuch"] {
        assert_not_found(query(&ctx, index).await, &format!("Query {index}"));
        assert_not_found(scan(&ctx, index).await, &format!("Scan {index}"));
    }
}

/// A `DELETING` table still has its row and its index rows: the index is
/// served and an unknown name keeps the index refusal.
#[tokio::test]
async fn a_deleting_table_serves_its_index_and_refuses_an_unknown_one() {
    let mut ctx = context("5").await;
    create(&ctx).await;
    // CreateTable is CREATING for the delay as well; wait it out.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while ctx
        .storage
        .table_key_info(&ctx.account_id, TABLE)
        .await
        .is_err()
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the table never became ACTIVE"
        );
        ctx.storage
            .process_control_plane_transitions()
            .await
            .expect("control plane pass");
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    let held = key_info(&ctx).await;
    delete(&ctx).await;
    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(held));
    query(&ctx, "gsi1")
        .await
        .expect("Query gsi1 while DELETING");
    scan(&ctx, "gsi1").await.expect("Scan gsi1 while DELETING");
    assert_no_such_index(query(&ctx, "nosuch").await, "Query nosuch while DELETING");
    assert_no_such_index(scan(&ctx, "nosuch").await, "Scan nosuch while DELETING");
}

#[cfg(feature = "partiql")]
fn allow_all(ctx: &mut OperationContext) {
    struct Allow;
    impl crate::ItemAuthorizer for Allow {
        fn authorize<'a>(&'a self, _access: &'a crate::ItemAccess) -> crate::ItemAuthorization<'a> {
            Box::pin(async { Ok(()) })
        }
    }
    ctx.item_authorizer = Some(Arc::new(Allow));
}

#[cfg(feature = "partiql")]
const SELECT_GSI1: &str = "SELECT * FROM \"tbl\".\"gsi1\" WHERE g = 'x'";

#[cfg(feature = "partiql")]
async fn select(ctx: &OperationContext, statement: &str) -> Result<Value, DynamoDbError> {
    call(ctx, "ExecuteStatement", json!({"Statement": statement})).await
}

#[cfg(feature = "partiql")]
async fn batch_error(ctx: &OperationContext, statement: &str) -> Value {
    let batch = call(
        ctx,
        "BatchExecuteStatement",
        json!({"Statements": [{"Statement": statement}]}),
    )
    .await
    .expect("BatchExecuteStatement");
    batch["Responses"][0]["Error"].clone()
}

/// `ExecuteStatement` with key info of a table since deleted and created
/// again runs once more on a new read of the table, and answers for it: it
/// serves `gsi1` when the new table has it and refuses the name when it does
/// not. `BatchExecuteStatement` reads its tables uncached, so key info older
/// than the table only comes from a read made just before the recreate; it
/// answers as for a missing table.
#[cfg(feature = "partiql")]
#[tokio::test]
async fn a_partiql_index_read_by_the_id_of_a_replaced_table_answers_for_the_new_table() {
    for with_gsi in [true, false] {
        let mut ctx = context("0").await;
        allow_all(&mut ctx);
        create(&ctx).await;
        let old = key_info(&ctx).await;
        delete(&ctx).await;
        if with_gsi {
            create(&ctx).await;
        } else {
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
            .expect("CreateTable without gsi1");
        }
        ctx.authorized_key_info
            .insert(TABLE.to_owned(), Some(old.clone()));
        let answer = select(&ctx, SELECT_GSI1).await;
        if with_gsi {
            let body = answer.unwrap_or_else(|e| panic!("ExecuteStatement: {e:?}"));
            assert_eq!(body["Items"], json!([]), "{body}");
        } else {
            match answer {
                Err(DynamoDbError::ValidationException(msg)) => {
                    assert_eq!(msg, "The table does not have the specified index");
                }
                other => panic!("ExecuteStatement without gsi1: {other:?}"),
            }
        }
        ctx.authorized_key_info.insert(TABLE.to_owned(), Some(old));
        assert_eq!(
            batch_error(&ctx, SELECT_GSI1).await,
            json!({"Code": "ResourceNotFound", "Message": "Requested resource not found"}),
            "BatchExecuteStatement, gsi1 on the new table: {with_gsi}"
        );
    }
}

/// `ExecuteStatement` with key info of a deleted table answers as on a
/// missing table, after one more run.
#[cfg(feature = "partiql")]
#[tokio::test]
async fn a_partiql_index_read_of_a_deleted_table_is_not_found() {
    let (mut ctx, invalidations, _) = on_double().await;
    allow_all(&mut ctx);
    delete(&ctx).await;
    let before = invalidations.0.load(Ordering::SeqCst);
    assert_not_found(select(&ctx, SELECT_GSI1).await, "ExecuteStatement");
    assert_eq!(invalidations.0.load(Ordering::SeqCst) - before, 1);
}

/// A projected call (`COUNT(*)`) on an index of a deleted table is refused
/// for the call, as on a missing table, and so is one whose table read would
/// fail: the call is refused ahead of that read.
#[cfg(feature = "partiql")]
#[tokio::test]
async fn a_partiql_count_on_an_index_of_a_deleted_table_is_refused_for_the_call() {
    let count = "SELECT COUNT(*) FROM \"tbl\".\"gsi1\" WHERE g = 'x'";
    let mut ctx = context("0").await;
    allow_all(&mut ctx);
    let missing = format!("{:?}", select(&ctx, count).await);
    assert!(missing.contains("ValidationException"), "{missing}");

    let (mut ctx, _, storage) = on_double().await;
    allow_all(&mut ctx);
    delete(&ctx).await;
    assert_eq!(format!("{:?}", select(&ctx, count).await), missing);
    *storage.table_read_error.lock().unwrap() = Some(StorageError::Transient("read".to_owned()));
    assert_eq!(format!("{:?}", select(&ctx, count).await), missing);
}

/// A vector index name with key info from before a recreate answers for the
/// table that key info named, as a GSI name does.
#[tokio::test]
async fn a_vector_index_read_by_the_id_of_a_replaced_table_is_not_found() {
    let mut ctx = context("0").await;
    let create_vector = || {
        call(
            &ctx,
            "CreateTable",
            json!({
                "TableName": TABLE,
                "BillingMode": "PAY_PER_REQUEST",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "VectorIndexes": [{
                    "IndexName": "vix",
                    "Dimensions": 4,
                    "DistanceFunction": "COSINE",
                    "VectorAttribute": {"AttributeName": "emb"},
                    "Projection": {"ProjectionType": "ALL"}
                }]
            }),
        )
    };
    create_vector().await.expect("CreateTable");
    let old = key_info(&ctx).await;
    delete(&ctx).await;
    create_vector().await.expect("CreateTable again");
    let fresh = query(&ctx, "vix").await;
    assert!(
        !matches!(fresh, Err(DynamoDbError::ResourceNotFoundException(_))),
        "the new table answers for its own index: {fresh:?}"
    );

    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(old));
    assert_not_found(query(&ctx, "vix").await, "Query vix");
    assert_not_found(scan(&ctx, "vix").await, "Scan vix");
}

/// The Query and Scan data reads resolve the index again. A miss there on a
/// table that is gone answers for the table and drops its cache entry.
#[tokio::test]
async fn a_data_read_index_miss_on_a_deleted_table_is_not_found() {
    let (ctx, invalidations, storage) = on_double().await;
    storage.gone.store(true, Ordering::SeqCst);
    assert_not_found(query(&ctx, "gsi1").await, "Query gsi1");
    assert_not_found(scan(&ctx, "gsi1").await, "Scan gsi1");
    assert_not_found(
        call(
            &ctx,
            "Scan",
            json!({
                "TableName": TABLE,
                "IndexName": "gsi1",
                "Segment": 0,
                "TotalSegments": 2,
                "ExclusiveStartKey": {"pk": {"S": "a"}, "g": {"S": "x"}}
            }),
        )
        .await,
        "parallel Scan gsi1 with a start key",
    );
    assert_eq!(invalidations.0.load(Ordering::SeqCst), 3);
}

/// The table read that decides the answer for a missing index name fails:
/// the request fails with it, a 503 for a transient or connection fault and a
/// 500 for any other, and the name is not refused.
#[tokio::test]
async fn a_failed_table_read_is_not_an_index_refusal() {
    let (ctx, invalidations, storage) = on_double().await;
    for (fault, unavailable) in [
        (StorageError::Transient("read".to_owned()), true),
        (StorageError::Connection("read".to_owned()), true),
        (StorageError::Internal("read".to_owned()), false),
    ] {
        *storage.table_read_error.lock().unwrap() = Some(fault.clone());
        for (what, answer) in [
            ("Query", query(&ctx, "nosuch").await),
            ("Scan", scan(&ctx, "nosuch").await),
        ] {
            let ok = if unavailable {
                matches!(answer, Err(DynamoDbError::ServiceUnavailable(_)))
            } else {
                matches!(answer, Err(DynamoDbError::InternalServerError(_)))
            };
            assert!(ok, "{what} nosuch, {fault:?}: {answer:?}");
        }
    }
    assert_eq!(invalidations.0.load(Ordering::SeqCst), 0);
}

/// An index miss on the table the key info names keeps the index refusal and
/// the cache entry.
#[tokio::test]
async fn an_index_miss_on_a_live_table_keeps_its_cache_entry() {
    let (ctx, invalidations, _) = on_double().await;
    assert_no_such_index(query(&ctx, "nosuch").await, "Query nosuch");
    assert_no_such_index(scan(&ctx, "nosuch").await, "Scan nosuch");
    assert_eq!(invalidations.0.load(Ordering::SeqCst), 0);
}
