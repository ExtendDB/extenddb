// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member bounds and the name checks of `SearchVectors`, and their order
//! against the other request checks.
//!
//! Measured on DynamoDB in us-east-1 on 2026-12-25, each request twice with
//! the same answer, on table names that do not exist: the `IndexName`
//! length, the `SearchVector` length, the `TableName` length of 1 to 1024 and
//! a `TopK` below 1 are listed together in one message. Then a bare table
//! name of fewer than 3 or more than 255 characters gets its length clause
//! alone, a name outside the pattern the pattern clause, and an `IndexName`
//! outside the pattern its pattern clause, each with no count in front and
//! ahead of `ReturnConsumedCapacity`, a `TopK` above 100, the `SearchVector`
//! element types, the expression maps and the condition.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use tempfile::TempDir;

use crate::OperationContext;
use crate::test_context::catalog_context;

const PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

fn body(fault: &Value) -> Value {
    let mut body = json!({
        "TableName": "missing",
        "IndexName": "vidx",
        "SearchVector": [{"N": "0.1"}],
        "TopK": 1,
    });
    for (member, value) in fault.as_object().unwrap() {
        body[member] = value.clone();
    }
    body
}

async fn message(ctx: &OperationContext, fault: &Value) -> String {
    match crate::handle_search_vectors(body(fault), ctx).await {
        Err(DynamoDbError::ValidationException(m)) => m,
        Err(other) => panic!("{fault}: {other:?}"),
        Ok(_) => panic!("{fault}: the request was answered"),
    }
}

fn table_clause(name: &str, clause: &str) -> String {
    format!("Value '{name}' at 'tableName' failed to satisfy constraint: {clause}")
}

/// The later faults the name checks answer ahead of.
fn later_faults() -> [Value; 9] {
    [
        json!({}),
        json!({"ProjectionExpression": "a,,b"}),
        json!({"ExpressionAttributeValues": {":v": {"S": "x"}}}),
        json!({"TopK": 101}),
        json!({"SearchVector": [{"S": "x"}]}),
        json!({"ReturnConsumedCapacity": "BAD"}),
        json!({"ExpressionAttributeNames": {}}),
        json!({"SearchConditionExpression": "a = = :v",
               "ExpressionAttributeValues": {":v": {"S": "x"}}}),
        json!({"IndexName": "bad idx"}),
    ]
}

#[tokio::test]
async fn a_bare_table_name_gets_one_clause_ahead_of_the_later_checks() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let short = "Member must have length greater than or equal to 3";
    let long = "Member must have length less than or equal to 255";
    let e200 = "\u{e9}".repeat(200);
    let rows = [
        ("a".to_owned(), short),
        ("ab".to_owned(), short),
        ("a!".to_owned(), short),
        ("a".repeat(256), long),
        (format!("{}!", "a".repeat(255)), long),
        ("bad name".to_owned(), PATTERN),
        // 200 characters in 400 bytes: the length counts characters.
        (e200, PATTERN),
        // 600 characters in 1200 bytes: inside the member bound, over 255.
        ("\u{e9}".repeat(600), long),
        // Both bounds count code points, not UTF-16 units: 128 U+1F600 is 256
        // units, 2 U+1F600 is 4, and 513 U+1F600 is 1026 (measured on
        // DynamoDB on 2026-12-31, twice each).
        ("\u{1F600}".repeat(128), PATTERN),
        ("\u{1F600}".repeat(2), short),
        ("\u{1F600}".repeat(513), long),
        // The member bound is 1024 inclusive.
        ("a".repeat(1024), long),
        // Only a lower-case `arn:` starts the ARN rules.
        (
            "ARN:aws:dynamodb:us-east-1:111122223333:table/ab".to_owned(),
            PATTERN,
        ),
    ];
    for (name, clause) in rows {
        for later in later_faults() {
            let mut fault = later.clone();
            fault["TableName"] = json!(name);
            assert_eq!(
                message(&ctx, &fault).await,
                table_clause(&name, clause),
                "{fault}"
            );
        }
    }
}

#[tokio::test]
async fn an_index_name_outside_the_pattern_answers_after_the_table_name() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let index = "Value 'bad idx' at 'indexName' failed to satisfy constraint: \
                 Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
    for later in &later_faults()[..8] {
        let mut fault = later.clone();
        fault["IndexName"] = json!("bad idx");
        assert_eq!(message(&ctx, &fault).await, index, "{fault}");
    }
    let fault = json!({"IndexName": "bad idx", "TableName": "ab"});
    assert_eq!(
        message(&ctx, &fault).await,
        table_clause("ab", "Member must have length greater than or equal to 3")
    );
}

#[tokio::test]
async fn the_member_bounds_are_listed_together_ahead_of_the_names() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let index = "Value at 'IndexName' failed to satisfy constraint: \
                 Member must have length greater than or equal to 3";
    let vector = "Value at 'SearchVector' failed to satisfy constraint: \
                  Member must have length greater than or equal to 1";
    let vector_long = "Value at 'SearchVector' failed to satisfy constraint: \
                       Member must have length less than or equal to 4096";
    let table = "Value at 'TableName' failed to satisfy constraint: \
                 Member must have length greater than or equal to 1";
    let table_long = "Value at 'TableName' failed to satisfy constraint: \
                      Member must have length less than or equal to 1024";
    let top_k = "Value at 'TopK' failed to satisfy constraint: \
                 Member must have value greater than or equal to 1";
    let one = |c: &str| format!("1 validation error detected: {c}");
    let rows = [
        (json!({"TableName": ""}), one(table)),
        (
            json!({"TableName": "", "ReturnConsumedCapacity": "BAD"}),
            one(table),
        ),
        (json!({"TableName": "", "IndexName": "bad idx"}), one(table)),
        (json!({"TableName": "a".repeat(1100)}), one(table_long)),
        (
            json!({"TableName": format!("{}!", "a".repeat(1099))}),
            one(table_long),
        ),
        (
            json!({"TableName": format!("arn:aws:dynamodb:us-east-1:111122223333:table/{}", "a".repeat(1100))}),
            one(table_long),
        ),
        (
            json!({"TableName": "", "TopK": 0}),
            format!("2 validation errors detected: {table}; {top_k}"),
        ),
        (
            json!({"TableName": "", "IndexName": "ab"}),
            format!("2 validation errors detected: {index}; {table}"),
        ),
        (
            json!({"TableName": "", "SearchVector": []}),
            format!("2 validation errors detected: {vector}; {table}"),
        ),
        (
            json!({"IndexName": "ab", "TopK": 0}),
            format!("2 validation errors detected: {index}; {top_k}"),
        ),
        (
            json!({"IndexName": "ab", "SearchVector": []}),
            format!("2 validation errors detected: {index}; {vector}"),
        ),
        (
            json!({"SearchVector": [], "TopK": 0}),
            format!("2 validation errors detected: {vector}; {top_k}"),
        ),
        (
            json!({"SearchVector": vec![json!({"N": "0.1"}); 4097], "TopK": 0}),
            format!("2 validation errors detected: {vector_long}; {top_k}"),
        ),
        (
            json!({"IndexName": "ab", "SearchVector": [], "TopK": 0, "TableName": ""}),
            format!("4 validation errors detected: {index}; {vector}; {table}; {top_k}"),
        ),
        (
            json!({"TableName": "ab", "IndexName": "ab", "TopK": 0}),
            format!("2 validation errors detected: {index}; {top_k}"),
        ),
        (json!({"TableName": "bad name", "TopK": -5}), one(top_k)),
        (json!({"TableName": "a!", "SearchVector": []}), one(vector)),
    ];
    for (fault, expected) in rows {
        assert_eq!(message(&ctx, &fault).await, expected, "{fault}");
    }
}

/// Names inside the bounds and the pattern, and a name that starts with
/// `arn:`, which goes to the ARN rules (none here), reach the table lookup.
/// Measured on DynamoDB on 2026-12-25: `abc` and 255 `a` answer
/// ResourceNotFoundException.
#[tokio::test]
async fn names_inside_the_bounds_reach_the_table_lookup() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    for name in ["abc".to_owned(), "a".repeat(255), "arn:x:y".to_owned()] {
        let fault = json!({"TableName": name});
        match crate::handle_search_vectors(body(&fault), &ctx).await {
            Err(DynamoDbError::ResourceNotFoundException(_)) => {}
            Err(other) => panic!("{fault}: {other:?}"),
            Ok(_) => panic!("{fault}: the request was answered"),
        }
    }
}

/// The bare name bounds are the deployment's `[limits]`, so a table that
/// CreateTable accepted under raised limits reaches the table lookup. A
/// maximum above 1024 raises the member bound to it.
#[tokio::test]
async fn raised_limits_widen_the_bare_name_bounds() {
    let dir = TempDir::new().unwrap();
    let mut ctx = catalog_context(&dir).await;
    ctx.limits = std::sync::Arc::new(extenddb_core::limits::LimitsConfig {
        min_table_name_length: 2,
        max_table_name_length: 1100,
        ..extenddb_core::limits::LimitsConfig::default()
    });
    for name in ["ab".to_owned(), "a".repeat(260), "a".repeat(1100)] {
        let fault = json!({"TableName": name});
        match crate::handle_search_vectors(body(&fault), &ctx).await {
            Err(DynamoDbError::ResourceNotFoundException(_)) => {}
            Err(other) => panic!("{name}: {other:?}"),
            Ok(_) => panic!("{name}: the request was answered"),
        }
    }
    let fault = json!({"TableName": "a"});
    assert_eq!(
        message(&ctx, &fault).await,
        table_clause("a", "Member must have length greater than or equal to 3")
    );
    let fault = json!({"TableName": "a".repeat(1101)});
    assert_eq!(
        message(&ctx, &fault).await,
        "1 validation error detected: Value at 'TableName' failed to satisfy constraint: \
         Member must have length less than or equal to 1024"
    );
}

/// A backend without vector search refuses the request only after the member
/// bounds and the name checks, which the service makes for every request.
/// Its storage double comes from the backup tests.
#[cfg(feature = "backup")]
#[tokio::test]
async fn the_request_checks_answer_ahead_of_a_backend_without_vector_search() {
    let storage: std::sync::Arc<dyn extenddb_storage::StorageEngine> =
        std::sync::Arc::new(crate::backup::tests::Fake::default());
    assert!(storage.as_vector_search().is_none());
    let limits = extenddb_core::limits::LimitsConfig::default();
    let top_k = "1 validation error detected: Value at 'TopK' failed to satisfy constraint: \
                 Member must have value greater than or equal to 1";
    let index = "Value 'bad idx' at 'indexName' failed to satisfy constraint: \
                 Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
    let rows = [
        (json!({"TopK": 0}), top_k.to_owned()),
        (
            json!({"TableName": "ab"}),
            table_clause("ab", "Member must have length greater than or equal to 3"),
        ),
        (json!({"IndexName": "bad idx"}), index.to_owned()),
        (
            json!({}),
            "SearchVectors is not supported by this storage backend".to_owned(),
        ),
    ];
    for (fault, expected) in rows {
        let request = body(&fault);
        let answer = crate::check_search_vectors_request(
            &request,
            request.to_string().as_bytes(),
            &storage,
            "123456789012",
            &limits,
            &|_| Ok(()),
        )
        .await;
        match answer {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, expected, "{fault}"),
            Err(other) => panic!("{fault}: {other:?}"),
            Ok(_) => panic!("{fault}: the request passed"),
        }
    }
}
