// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The expression-map checks of `SearchVectors` answer ahead of a missing
//! table and a dimension mismatch, under either grammar.
//!
//! Measured on DynamoDB on 2026-11-23, two runs each: an empty
//! `ExpressionAttributeValues` or `ExpressionAttributeNames` answers
//! "<map> must not be empty" against a missing table and with a two-element
//! `SearchVector` on a four-dimension index; with valid maps the same
//! requests answer ResourceNotFoundException and the dimension message. The
//! combined size check answers ahead of a missing table too.

use std::time::Duration;

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_storage::server_components::ServerComponentsOptions;
use extenddb_storage_sqlite::SqliteConfig;
use tempfile::TempDir;

use crate::OperationContext;

/// A context on a bootstrapped SQLite catalog in `dir`, where a table is
/// created ACTIVE.
async fn context(dir: &TempDir) -> OperationContext {
    let config = SqliteConfig {
        path: dir.path().join("catalog.sqlite").display().to_string(),
        pool_size: 2,
    };
    let mut options = ServerComponentsOptions::default();
    options.bootstrap_if_uninitialized = true;
    options.release = "test";
    let components =
        (extenddb_storage_sqlite::backend().server_components)(&config, "us-east-1", options)
            .await
            .unwrap_or_else(|e| panic!("server components: {e:?}"));
    let account_id = components
        .catalog_store
        .default_account_id()
        .await
        .unwrap()
        .expect("the bootstrapped account");
    components
        .catalog_store
        .set_setting("control_plane_delay_seconds", "0")
        .await
        .unwrap();
    crate::test_context::context_on(components.engine, &account_id)
}

/// A table "tbl" with a four-dimension vector index "vix" whose HASH element
/// is `Country`, once the index serves searches.
async fn table(ctx: &OperationContext) {
    crate::handle_create_table(
        json!({
            "TableName": "tbl",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "id", "AttributeType": "S"},
                {"AttributeName": "Country", "AttributeType": "S"}
            ],
            "VectorIndexes": [{
                "IndexName": "vix",
                "Dimensions": 4,
                "DistanceFunction": "COSINE",
                "VectorAttribute": {"AttributeName": "emb"},
                "SearchSchema": [
                    {"AttributeName": "Country", "SearchSchemaElementType": "HASH"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
        ctx,
    )
    .await
    .expect("CreateTable");
    let probe = request("tbl", 4, Some(json!({":us": {"S": "US"}})), None);
    for _ in 0..200 {
        match crate::handle_search_vectors(probe.clone(), ctx).await {
            Ok(_) => return,
            Err(_) => tokio::time::sleep(Duration::from_millis(25)).await,
        }
    }
    panic!("the vector index did not become ACTIVE");
}

fn request(table: &str, dims: usize, values: Option<Value>, names: Option<Value>) -> Value {
    let mut body = json!({
        "TableName": table,
        "IndexName": "vix",
        "SearchVector": vec![json!({"N": "1"}); dims],
        "TopK": 5,
        "SearchConditionExpression": "Country = :us",
    });
    if let Some(values) = values {
        body["ExpressionAttributeValues"] = values;
    }
    if let Some(names) = names {
        body["ExpressionAttributeNames"] = names;
    }
    body
}

async fn answer(ctx: &OperationContext, body: Value) -> DynamoDbError {
    match crate::handle_search_vectors(body, ctx).await {
        Ok(_) => panic!("the request was answered"),
        Err(e) => e,
    }
}

fn validation(message: &str) -> impl Fn(&DynamoDbError) -> bool + '_ {
    move |e| matches!(e, DynamoDbError::ValidationException(m) if m == message)
}

fn us() -> Option<Value> {
    Some(json!({":us": {"S": "US"}}))
}

#[tokio::test]
async fn an_empty_map_answers_before_a_missing_table() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir).await;
    let values_empty = answer(&ctx, request("missing", 4, Some(json!({})), None)).await;
    assert!(
        validation("ExpressionAttributeValues must not be empty")(&values_empty),
        "{values_empty:?}"
    );
    let names_empty = answer(&ctx, request("missing", 4, us(), Some(json!({})))).await;
    assert!(
        validation("ExpressionAttributeNames must not be empty")(&names_empty),
        "{names_empty:?}"
    );
    let missing = answer(&ctx, request("missing", 4, us(), None)).await;
    assert!(
        matches!(missing, DynamoDbError::ResourceNotFoundException(_)),
        "{missing:?}"
    );
}

#[tokio::test]
async fn an_empty_map_answers_before_a_dimension_mismatch() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir).await;
    table(&ctx).await;
    let values_empty = answer(&ctx, request("tbl", 2, Some(json!({})), None)).await;
    assert!(
        validation("ExpressionAttributeValues must not be empty")(&values_empty),
        "{values_empty:?}"
    );
    let names_empty = answer(&ctx, request("tbl", 2, us(), Some(json!({})))).await;
    assert!(
        validation("ExpressionAttributeNames must not be empty")(&names_empty),
        "{names_empty:?}"
    );
    let mismatch = answer(&ctx, request("tbl", 2, us(), None)).await;
    assert!(
        validation("Input search vector dimension 2 does not match vector index dimension 4")(
            &mismatch
        ),
        "{mismatch:?}"
    );
}

/// The combined size of the condition and its substitutions counts a name at
/// each use, and answers ahead of the table lookup. Measured on DynamoDB in
/// us-east-1 on 2026-11-25 on a table name that does not exist, each request
/// twice with the same answer: one 65,533-byte name `#x0` in 17 conditions
/// `#x0 = :s AND ...` (1,114,277 bytes) answers the size refusal, and in 15
/// conditions (983,185 bytes) ResourceNotFoundException. The equality-only
/// grammar refuses a repeated attribute first, so the test runs only with the
/// extended grammar.
#[cfg(feature = "search-inequality-filters")]
#[tokio::test]
async fn the_size_counts_a_name_at_each_use_before_a_missing_table() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir).await;
    let body = |conditions: usize| {
        let mut body = request("missing", 4, us(), Some(json!({"#x0": "x".repeat(65_533)})));
        body["ExpressionAttributeValues"] = json!({":s": {"S": "US"}});
        body["SearchConditionExpression"] = json!(vec!["#x0 = :s"; conditions].join(" AND "));
        body
    };
    let refused = answer(&ctx, body(17)).await;
    assert!(
        validation(
            "Invalid SearchConditionExpression: Expression size has exceeded the maximum \
             allowed size;"
        )(&refused),
        "{refused:?}"
    );
    let missing = answer(&ctx, body(15)).await;
    assert!(
        matches!(missing, DynamoDbError::ResourceNotFoundException(_)),
        "{missing:?}"
    );
}

/// A body that lacks a required member answers a ValidationException that
/// names the member, ahead of a missing table. The service answers it so, with
/// the position of the body's closing brace after the member name (measured on
/// 2026-11-24, 2026-12-05 and 2026-12-07 in us-east-1). With several members
/// missing, it names the first in the order `IndexName`, `SearchVector`,
/// `TableName`, `TopK`, which is the order `SearchVectorsInput` declares them.
#[tokio::test]
async fn a_body_without_a_required_member_answers_validation_before_a_missing_table() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir).await;
    let rows: [(&[&str], &str); 15] = [
        (&["TopK"], "TopK"),
        (&["TableName"], "TableName"),
        (&["IndexName"], "IndexName"),
        (&["SearchVector"], "SearchVector"),
        (&["TableName", "TopK"], "TableName"),
        (&["SearchVector", "TopK"], "SearchVector"),
        (&["TableName", "IndexName"], "IndexName"),
        (&["TableName", "SearchVector"], "SearchVector"),
        (&["IndexName", "SearchVector"], "IndexName"),
        (&["IndexName", "TopK"], "IndexName"),
        (&["TableName", "IndexName", "SearchVector"], "IndexName"),
        (&["TableName", "IndexName", "TopK"], "IndexName"),
        (&["TableName", "SearchVector", "TopK"], "SearchVector"),
        (&["IndexName", "SearchVector", "TopK"], "IndexName"),
        (
            &["TableName", "IndexName", "SearchVector", "TopK"],
            "IndexName",
        ),
    ];
    for (removed, named) in rows {
        let mut body = request("missing", 4, us(), None);
        for member in removed {
            body.as_object_mut().unwrap().remove(*member);
        }
        let refused = answer(&ctx, body).await;
        assert!(
            validation(&format!("missing field `{named}`"))(&refused),
            "without {removed:?}: {refused:?}"
        );
    }
}

/// A `ReturnConsumedCapacity` outside its set answers after a missing member,
/// as the service does (the review of #1568 measured `TopK` missing with
/// "BAD" and "total", and each other member missing with "BAD"). A value of
/// the wrong JSON type fails the read at once, and with every member present
/// the enum refusal answers as it did.
#[tokio::test]
async fn a_missing_member_answers_before_a_bad_return_consumed_capacity() {
    let dir = TempDir::new().unwrap();
    let ctx = context(&dir).await;
    for (member, value) in [
        ("TopK", "BAD"),
        ("TopK", "total"),
        ("SearchVector", "BAD"),
        ("TableName", "BAD"),
        ("IndexName", "BAD"),
    ] {
        let mut body = request("missing", 4, us(), None);
        body.as_object_mut().unwrap().remove(member);
        body["ReturnConsumedCapacity"] = json!(value);
        let refused = answer(&ctx, body.clone()).await;
        assert!(
            validation(&format!("missing field `{member}`"))(&refused),
            "without {member}, {value}: {refused:?}"
        );
        assert!(crate::search_vectors_lacks_required_member(&body));
    }

    let mut complete = request("missing", 4, us(), None);
    complete["ReturnConsumedCapacity"] = json!("BAD");
    let refused = answer(&ctx, complete.clone()).await;
    assert!(
        matches!(&refused, DynamoDbError::ValidationException(m)
            if m.starts_with("1 validation error detected: Value 'BAD' at 'returnConsumedCapacity'")),
        "{refused:?}"
    );
    assert!(!crate::search_vectors_lacks_required_member(&complete));

    // The enum refusal still answers ahead of another wrong-typed member, as
    // it does on main, whether or not a required member is also missing.
    for (member, wrong) in [("TopK", json!("x")), ("TableName", json!(5))] {
        // ReturnConsumedCapacity goes first, so the answer holds whether the
        // build reads members as written (serde_json/preserve_order) or sorted.
        let mut typed = serde_json::Map::new();
        typed.insert("ReturnConsumedCapacity".into(), json!("BAD"));
        for (k, v) in request("missing", 4, us(), None).as_object().unwrap() {
            typed.insert(k.clone(), v.clone());
        }
        typed.insert(member.into(), wrong.clone());
        let typed = serde_json::Value::Object(typed);
        let mut lacking = typed.clone();
        lacking.as_object_mut().unwrap().remove("IndexName");
        for body in [typed, lacking] {
            let refused = answer(&ctx, body.clone()).await;
            assert!(
                matches!(&refused, DynamoDbError::ValidationException(m)
                    if m.starts_with("1 validation error detected: Value 'BAD' at 'returnConsumedCapacity'")),
                "{member} {wrong}: {refused:?}"
            );
            assert!(!crate::search_vectors_lacks_required_member(&body));
        }
    }

    let mut wrong_type = request("missing", 4, us(), None);
    wrong_type.as_object_mut().unwrap().remove("TopK");
    wrong_type["ReturnConsumedCapacity"] = json!(5);
    let refused = answer(&ctx, wrong_type.clone()).await;
    assert!(
        matches!(refused, DynamoDbError::SerializationException(_)),
        "{refused:?}"
    );
    assert!(!crate::search_vectors_lacks_required_member(&wrong_type));
}
