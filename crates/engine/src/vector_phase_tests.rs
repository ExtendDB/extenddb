// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Writes giving a search-schema attribute a wrong type, against the SQLite
//! backend in process, while a vector index `UpdateTable` added allocates its
//! resources, while it backfills, and once it is ACTIVE.
//!
//! Measured in us-east-1 on 2026-12-18, on two tables each: with
//! `SearchSchema` `[yy HASH]` and `yy` S, a PutItem giving `yy` an N, NULL or
//! SS value, `UpdateItem` `SET yy = :n`, a BatchWriteItem put, a
//! TransactWriteItems Put and Update, and a PartiQL INSERT giving `yy` an N
//! answered 200 while the index reported `CREATING` with `Backfilling` false.
//! Once it reported `Backfilling` true, and once it was ACTIVE, the same writes
//! answered "One or more parameter values were invalid. Attribute 'yy' type
//! mismatch. Expected: S, Actual: N. IndexName: vix2" (`Actual: NULL`,
//! `Actual: SS`), inside a `TransactionCanceledException` for the transaction,
//! and a `ValidationException` of its own wording for the PartiQL INSERT.
//!
//! The key info is put in the request's authorized snapshot as it was read
//! during the allocation phase, as authorization or the key-info cache leaves
//! it for a request after the build task moved the index on.

use std::time::Duration;

use extenddb_core::error::DynamoDbError;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::{OperationContext, dispatch};

const TABLE: &str = "tbl";
const MISMATCH: &str = "One or more parameter values were invalid. Attribute 'yy' type \
                        mismatch. Expected: S, Actual: ";

async fn context(allocation_ms: &str, backfilling_ms: &str) -> OperationContext {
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
    settings
        .set_setting("vector_allocation_phase_delay_ms", allocation_ms)
        .await
        .expect("the allocation phase is set");
    settings
        .set_setting("vector_index_min_creating_ms", backfilling_ms)
        .await
        .expect("the backfilling phase is set");
    let account_id = settings
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    crate::test_context::context_on(components.engine, &account_id)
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

async fn vix2_status(ctx: &OperationContext) -> (String, Option<bool>) {
    let table = call(ctx, "DescribeTable", json!({"TableName": TABLE}))
        .await
        .expect("DescribeTable");
    let vix2 = &table["Table"]["VectorIndexes"][0];
    (
        vix2["IndexStatus"]
            .as_str()
            .expect("IndexStatus")
            .to_owned(),
        vix2["Backfilling"].as_bool(),
    )
}

/// A table `pk` S and a `vix2` on `emb2` searching `yy` S, still allocating,
/// with the key info read then held in the context's snapshot.
async fn setup(allocation_ms: &str, backfilling_ms: &str) -> OperationContext {
    let mut ctx = context(allocation_ms, backfilling_ms).await;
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
    call(
        &ctx,
        "UpdateTable",
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "yy", "AttributeType": "S"},
                {"AttributeName": "qq", "AttributeType": "S"}
            ],
            "VectorIndexUpdates": [{"Create": {
                "IndexName": "vix2",
                "VectorAttribute": {"AttributeName": "emb2"},
                "Dimensions": 3,
                "DistanceFunction": "COSINE",
                "Projection": {"ProjectionType": "ALL"},
                "SearchSchema": [{"AttributeName": "yy", "SearchSchemaElementType": "HASH"}]
            }}]
        }),
    )
    .await
    .expect("UpdateTable");
    assert_eq!(
        vix2_status(&ctx).await,
        ("CREATING".to_owned(), Some(false))
    );
    let held = ctx
        .storage
        .table_key_info(&ctx.account_id, TABLE)
        .await
        .expect("key info");
    assert!(held.vector_indexes[0].allocating, "{held:?}");
    ctx.authorized_key_info.insert(TABLE.to_owned(), Some(held));
    #[cfg(feature = "partiql")]
    allow_all(&mut ctx);
    ctx
}

#[cfg(feature = "partiql")]
fn allow_all(ctx: &mut OperationContext) {
    struct Allow;
    impl crate::ItemAuthorizer for Allow {
        fn authorize<'a>(&'a self, _access: &'a crate::ItemAccess) -> crate::ItemAuthorization<'a> {
            Box::pin(async { Ok(()) })
        }
    }
    ctx.item_authorizer = Some(std::sync::Arc::new(Allow));
}

/// Every write shape, labelled, with the `Actual` token its mismatch names.
fn writes(tag: &str) -> Vec<(&'static str, &'static str, Value, &'static str)> {
    let emb = json!({"L": [{"N": "0.1"}, {"N": "0.2"}, {"N": "0.3"}]});
    let put = |pk: &str, yy: Value| json!({"TableName": TABLE, "Item": {"pk": {"S": format!("{tag}-{pk}")}, "yy": yy, "emb2": emb}});
    let n = json!({"N": "1"});
    let set_n = |pk: &str| {
        json!({"TableName": TABLE, "Key": {"pk": {"S": format!("{tag}-{pk}")}},
               "UpdateExpression": "SET yy = :n",
               "ExpressionAttributeValues": {":n": {"N": "1"}}})
    };
    #[cfg_attr(not(feature = "partiql"), allow(unused_mut))]
    let mut out = vec![
        ("PutItem N", "PutItem", put("pn", n.clone()), "N"),
        (
            "PutItem NULL",
            "PutItem",
            put("pnull", json!({"NULL": true})),
            "NULL",
        ),
        (
            "PutItem SS",
            "PutItem",
            put("pss", json!({"SS": ["a"]})),
            "SS",
        ),
        ("UpdateItem SET N", "UpdateItem", set_n("un"), "N"),
        (
            "BatchWriteItem Put N",
            "BatchWriteItem",
            json!({"RequestItems": {TABLE: [{"PutRequest": {"Item": put("bn", n.clone())["Item"]}}]}}),
            "N",
        ),
        (
            "TransactWriteItems Put N",
            "TransactWriteItems",
            json!({"TransactItems": [{"Put": put("tn", n.clone())}]}),
            "N",
        ),
        (
            "TransactWriteItems Update N",
            "TransactWriteItems",
            json!({"TransactItems": [{"Update": set_n("tun")}]}),
            "N",
        ),
    ];
    #[cfg(feature = "partiql")]
    out.push((
        "PartiQL INSERT N",
        "ExecuteStatement",
        json!({"Statement": format!("INSERT INTO \"{TABLE}\" VALUE {{'pk': '{tag}-qin', 'yy': 1}}")}),
        "N",
    ));
    out
}

#[tokio::test]
async fn an_allocating_index_takes_a_wrong_typed_search_schema_attribute() {
    let ctx = setup("60000", "0").await;
    for (label, operation, body, _) in writes("c") {
        let answer = call(&ctx, operation, body).await;
        assert!(answer.is_ok(), "{label}: {answer:?}");
    }
    assert_eq!(
        vix2_status(&ctx).await,
        ("CREATING".to_owned(), Some(false))
    );
}

/// Wait until `vix2` reports `phase`.
async fn wait_for(ctx: &OperationContext, phase: (&str, Option<bool>)) {
    for _ in 0..500 {
        let (status, backfilling) = vix2_status(ctx).await;
        if (status.as_str(), backfilling) == phase {
            return;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("vix2 never reported {phase:?}");
}

/// Every write shape is refused with the mismatch.
async fn assert_refused(ctx: &OperationContext, tag: &str) {
    for (label, operation, body, actual) in writes(tag) {
        let expected = format!("{MISMATCH}{actual}. IndexName: vix2");
        match call(ctx, operation, body).await {
            // The service words the PartiQL refusal its own way ("Type mismatch
            // for Index Key yy Expected: S Actual: N IndexName: vix2"), which
            // this does not pin.
            Err(DynamoDbError::ValidationException(_)) if label.starts_with("PartiQL") => {}
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, expected, "{label}"),
            Err(DynamoDbError::TransactionCanceledException {
                message,
                cancellation_reasons: reasons,
            }) => {
                assert!(
                    reasons
                        .iter()
                        .any(|r| r.message.as_deref() == Some(expected.as_str())),
                    "{label}: {message} {reasons:?}"
                );
            }
            other => panic!("{label}: expected the mismatch, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_backfilling_index_refuses_it_with_key_info_read_while_allocating() {
    let ctx = setup("300", "60000").await;
    wait_for(&ctx, ("CREATING", Some(true))).await;
    assert_refused(&ctx, "b").await;
    assert_eq!(vix2_status(&ctx).await, ("CREATING".to_owned(), Some(true)));
}

#[tokio::test]
async fn an_active_index_refuses_it_with_key_info_read_while_allocating() {
    let ctx = setup("300", "0").await;
    wait_for(&ctx, ("ACTIVE", None)).await;
    assert_refused(&ctx, "a").await;
}
