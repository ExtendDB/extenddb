// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `SearchVectors` body that is a JSON array is read by position, with the
//! members in alphabetical order: `ExpressionAttributeNames`,
//! `ExpressionAttributeValues`, `IndexName`, `ProjectionExpression`,
//! `ReturnConsumedCapacity`, `SearchConditionExpression`, `SearchVector`,
//! `TableName`, `TopK`.
//!
//! Measured on DynamoDB in us-east-1 on 2026-12-25, each body twice with the
//! same answer, against a table that does not exist. A body in that order
//! answers ResourceNotFoundException, and the engine's member checks answer
//! it as an object body. A body that starts with the table name answers that
//! the first member is not a map. The message texts and the error class of an
//! array of another length are #1690. The server reads a nine-value array as
//! its object before its name checks and its authorization
//! (`crates/server/src/search_vectors_array_tests.rs`).

use serde_json::{Value, json};
use tempfile::TempDir;

use extenddb_core::error::DynamoDbError;

use crate::OperationContext;
use crate::test_context::catalog_context;

/// The nine members in the service's order. `topk` is the raw `TopK` value.
fn body(table: &str, members: &[(usize, Value)], topk: Value) -> Value {
    let mut v = vec![
        Value::Null,
        Value::Null,
        json!("vix"),
        Value::Null,
        Value::Null,
        Value::Null,
        json!([{"N": "1"}, {"N": "2"}, {"N": "3"}, {"N": "4"}]),
        json!(table),
        topk,
    ];
    for (at, value) in members {
        v[*at].clone_from(value);
    }
    Value::Array(v)
}

async fn answer(ctx: &OperationContext, body: Value) -> DynamoDbError {
    match crate::handle_search_vectors(body, ctx).await {
        Ok(_) => panic!("the request was answered"),
        Err(e) => e,
    }
}

fn serialization(e: &DynamoDbError, text: &str) -> bool {
    matches!(e, DynamoDbError::SerializationException(m) if m.contains(text))
}

#[tokio::test]
async fn an_array_body_is_read_in_alphabetical_member_order() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    for members in [
        vec![],
        vec![(4, json!("NONE"))],
        vec![(4, json!("TOTAL"))],
        vec![(5, json!("Country = :c")), (1, json!({":c": {"S": "US"}}))],
    ] {
        let e = answer(&ctx, body("missing", &members, json!(5))).await;
        assert!(
            matches!(e, DynamoDbError::ResourceNotFoundException(_)),
            "{members:?}: {e:?}"
        );
    }
    // Each text as the service sends it (step0-1621-live.jsonl and the
    // review's rows, 2026-12-25). The last three bodies hold two faults, and
    // the service answers the first of its checks.
    const TOPK: &str = "1 validation error detected: Value at 'TopK' failed to satisfy \
                        constraint: Member must have value greater than or equal to 1";
    const INDEX_NAME: &str = "1 validation error detected: Value at 'IndexName' failed to \
                              satisfy constraint: Member must have length greater than or \
                              equal to 3";
    let cases = [
        (vec![], json!(0), TOPK),
        (
            vec![(1, json!({}))],
            json!(5),
            "ExpressionAttributeValues must not be empty",
        ),
        (vec![(2, json!("ab"))], json!(5), INDEX_NAME),
        (vec![(1, json!({}))], json!(0), TOPK),
        (vec![(4, json!("BOGUS"))], json!(0), TOPK),
        (
            vec![(4, json!("BOGUS")), (2, json!("ab"))],
            json!(5),
            INDEX_NAME,
        ),
    ];
    for (members, topk, text) in cases {
        let e = answer(&ctx, body("missing", &members, topk)).await;
        assert!(
            matches!(&e, DynamoDbError::ValidationException(m) if m == text),
            "{members:?}: {e:?}"
        );
    }
    // The service sends the enum text without the prefix ExtendDB adds (#1690).
    let e = answer(&ctx, body("missing", &[(4, json!("BOGUS"))], json!(5))).await;
    assert!(
        matches!(&e, DynamoDbError::ValidationException(m)
            if m.ends_with("Value 'BOGUS' at 'returnConsumedCapacity' failed to satisfy \
                            constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]")),
        "{e:?}"
    );
}

/// Each member is read at its own position: a value of the wrong JSON type
/// there gets that member's type text.
#[tokio::test]
async fn a_wrong_type_is_named_at_its_position() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    for (at, value, text) in [
        (0, json!("x"), "invalid type: string \"x\", expected a map"),
        (2, Value::Null, "invalid type: null, expected a string"),
        (2, json!(5), "invalid type: integer `5`, expected a string"),
        (3, json!(5), "invalid type: integer `5`, expected a string"),
        (5, json!(5), "invalid type: integer `5`, expected a string"),
        (
            6,
            json!("x"),
            "invalid type: string \"x\", expected a sequence",
        ),
        (7, Value::Null, "invalid type: null, expected a string"),
        (8, json!("5"), "invalid type: string \"5\""),
    ] {
        let mut b = body("missing", &[], json!(5));
        b[at] = value;
        let e = answer(&ctx, b).await;
        assert!(serialization(&e, text), "{at}: {e:?}");
    }
}

/// The order `SearchVectorsInput` used to declare: the table name first.
#[tokio::test]
async fn a_body_that_starts_with_the_table_name_is_refused() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let vector = json!([{"N": "1"}, {"N": "2"}, {"N": "3"}]);
    for b in [
        json!(["missing", "vix", vector, 5]),
        json!(["missing", "vix", vector, 5, null, null, null, null, "NONE"]),
    ] {
        let e = answer(&ctx, b).await;
        assert!(
            serialization(&e, "invalid type: string \"missing\", expected a map"),
            "{e:?}"
        );
    }
}

/// An array body in the service's order searches the table it names, with
/// the `ReturnConsumedCapacity` it gives.
#[tokio::test]
async fn an_array_body_searches_its_table() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    super::order_tests::table(&ctx).await;
    let b = body(
        "tbl",
        &[
            (5, json!("Country = :us")),
            (1, json!({":us": {"S": "US"}})),
            (4, json!("TOTAL")),
        ],
        json!(5),
    );
    let out = crate::handle_search_vectors(b, &ctx)
        .await
        .expect("the search is answered");
    // The table exists only under its own name, and TOTAL adds the capacity.
    assert!(out.body["SearchResults"].is_array(), "{}", out.body);
    assert!(
        out.body["ConsumedCapacity"]["VectorSearchUnits"].is_number(),
        "{}",
        out.body
    );
}

/// An array of nine values becomes the object of its members in the order
/// the input type reads them, so both read alike. Any other body is kept.
#[test]
fn an_array_of_nine_values_becomes_the_object_of_its_members() {
    let values: Vec<Value> = (0..9).map(|i| json!(i)).collect();
    let object = super::request::array_as_object(Value::Array(values.clone()));
    let names: Vec<&str> = object
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        names,
        [
            "ExpressionAttributeNames",
            "ExpressionAttributeValues",
            "IndexName",
            "ProjectionExpression",
            "ReturnConsumedCapacity",
            "SearchConditionExpression",
            "SearchVector",
            "TableName",
            "TopK",
        ]
    );
    assert_eq!(
        object
            .as_object()
            .unwrap()
            .values()
            .cloned()
            .collect::<Vec<_>>(),
        values
    );
    for other in [
        json!([1, 2, 3, 4, 5, 6, 7, 8]),
        json!([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
        json!({"TopK": 5}),
        json!("x"),
    ] {
        assert_eq!(super::request::array_as_object(other.clone()), other);
    }
}

/// The object an array becomes reads as the array does, value for value.
#[tokio::test]
async fn an_array_and_its_object_get_one_answer() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    for (at, value) in [
        (0, json!("x")),
        (2, Value::Null),
        (4, json!("BOGUS")),
        (6, json!("x")),
        (7, json!("missing")),
        (8, json!(0)),
    ] {
        let mut b = body("missing", &[], json!(5));
        b[at] = value;
        let by_position = answer(&ctx, b.clone()).await;
        let by_name = answer(&ctx, super::request::array_as_object(b)).await;
        assert_eq!(format!("{by_position:?}"), format!("{by_name:?}"), "{at}");
    }
}
