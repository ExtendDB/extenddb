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
//! is `CREATING` (us-east-1, 2026-12-05 and 2026-12-09).

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::TableKeyInfo;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext, dispatch};

const TABLE: &str = "tbl";

async fn context(delay: &str) -> OperationContext {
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
    OperationContext {
        storage: components.engine,
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(account_id),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: AuthorizedKeyInfo::new(),
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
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
/// names the old table id. The new table answers a request that reads its own
/// key info.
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

/// The PartiQL reads of an index resolve it the same way.
#[cfg(feature = "partiql")]
#[tokio::test]
async fn a_partiql_index_read_by_the_id_of_a_replaced_table_is_not_found() {
    struct Allow;
    impl crate::ItemAuthorizer for Allow {
        fn authorize<'a>(&'a self, _access: &'a crate::ItemAccess) -> crate::ItemAuthorization<'a> {
            Box::pin(async { Ok(()) })
        }
    }
    let mut ctx = context("0").await;
    ctx.item_authorizer = Some(Arc::new(Allow));
    create(&ctx).await;
    let old = key_info(&ctx).await;
    delete(&ctx).await;
    create(&ctx).await;
    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(old));

    let select = format!("SELECT * FROM \"{TABLE}\".\"gsi1\" WHERE g = 'x'");
    assert_not_found(
        call(&ctx, "ExecuteStatement", json!({"Statement": select})).await,
        "ExecuteStatement",
    );
    let batch = call(
        &ctx,
        "BatchExecuteStatement",
        json!({"Statements": [{"Statement": select}]}),
    )
    .await
    .expect("BatchExecuteStatement");
    assert_eq!(
        batch["Responses"][0]["Error"],
        json!({"Code": "ResourceNotFound", "Message": "Requested resource not found"}),
        "{batch}"
    );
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

/// The table read that decides the answer fails: the request fails with it,
/// instead of being refused as a missing index. The catalog of
/// `memory_engine` has no tables, so every catalog read fails.
#[tokio::test]
async fn a_failed_table_read_is_not_an_index_refusal() {
    let ctx =
        crate::test_context::context_on(crate::test_context::memory_engine().await, "000000000000");
    let key_info = TableKeyInfo {
        table_name: TABLE.to_owned(),
        account_id: "000000000000".to_owned(),
        table_id: "id".to_owned(),
        ..TableKeyInfo::default()
    };
    let missing = extenddb_storage::error::StorageError::IndexNotFound("gsi1".to_owned());
    let answer = crate::index_helpers::index_read_result::<()>(&ctx, &key_info, Err(missing)).await;
    assert!(
        matches!(
            answer,
            Err(extenddb_storage::error::StorageError::Internal(_))
        ),
        "{answer:?}"
    );
}

/// The data read's `IndexNotFound` goes through the same check: another id
/// under the name answers `TableNotFound`, the same id keeps the refusal, and
/// any other result is passed on.
#[tokio::test]
async fn a_data_read_index_miss_answers_for_the_table() {
    use extenddb_storage::error::StorageError;
    let ctx = context("0").await;
    create(&ctx).await;
    let old = key_info(&ctx).await;
    delete(&ctx).await;
    create(&ctx).await;
    let new = key_info(&ctx).await;
    let miss = || Err::<(), _>(StorageError::IndexNotFound("gsi1".to_owned()));

    let answer = crate::index_helpers::index_read_result(&ctx, &old, miss()).await;
    assert!(
        matches!(answer, Err(StorageError::TableNotFound(_))),
        "{answer:?}"
    );
    let answer = crate::index_helpers::index_read_result(&ctx, &new, miss()).await;
    assert!(
        matches!(answer, Err(StorageError::IndexNotFound(_))),
        "{answer:?}"
    );
    let answer = crate::index_helpers::index_read_result(&ctx, &old, Ok(7)).await;
    assert!(matches!(answer, Ok(7)), "{answer:?}");
}
