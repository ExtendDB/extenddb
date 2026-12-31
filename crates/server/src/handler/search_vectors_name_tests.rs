// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! The `TableName` checks of `SearchVectors` through `handle_request`, against
//! an in-memory SQLite engine. A table ARN gets the
//! table name gate's ARN rules as one clause with no count in front, ahead of
//! `ReturnConsumedCapacity` and a `TopK` above 100, and a request whose names
//! pass reaches the table lookup. Measured on DynamoDB in us-east-1 on
//! 2026-12-25, each request twice with the same answer.

use serde_json::{Value, json};

use super::throttle_wire_tests::{build_state, call};

fn search(table: &str, extra: &Value) -> Value {
    let mut body = json!({
        "TableName": table,
        "IndexName": "vidx",
        "SearchVector": [{"N": "0.1"}],
        "TopK": 1,
    });
    for (member, value) in extra.as_object().unwrap() {
        body[member] = value.clone();
    }
    body
}

#[tokio::test]
async fn a_table_arn_gets_one_clause_ahead_of_the_later_checks() {
    let (state, _) = build_state().await;
    let arn = "arn:aws:dynamodb:us-east-1:111122223333:";
    let rows = [
        (
            format!("{arn}table/ab"),
            "Table name of ARN must have length greater than or equal to 3",
        ),
        (
            format!("{arn}table/a!"),
            "Table name of ARN must have length greater than or equal to 3",
        ),
        (
            format!("{arn}table/{}", "a".repeat(256)),
            "Table name of ARN must have length less than or equal to 255",
        ),
        (
            format!("{arn}table/bad name"),
            "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
        ),
        (format!("{arn}tablex/abc"), "Invalid resource type"),
    ];
    for (table, clause) in rows {
        for extra in [
            json!({}),
            json!({"ReturnConsumedCapacity": "BAD"}),
            json!({"TopK": 101}),
        ] {
            let (status, body) = call(&state, "SearchVectors", search(&table, &extra)).await;
            assert_eq!(status, 400, "{table} {extra}: {body}");
            assert_eq!(
                body["message"],
                format!("Value '{table}' at 'tableName' failed to satisfy constraint: {clause}"),
                "{extra}"
            );
        }
    }
}

#[tokio::test]
async fn names_that_pass_reach_the_table_lookup() {
    let (state, account) = build_state().await;
    // The messages name the row, not the request, which holds the account.
    for (row, table) in [
        ("bare", "missing".to_owned()),
        (
            "arn",
            format!("arn:aws:dynamodb:us-east-1:{account}:table/missing"),
        ),
    ] {
        let (status, body) = call(&state, "SearchVectors", search(&table, &json!({}))).await;
        assert_eq!(status, 400, "{row}");
        assert!(
            body["__type"]
                .as_str()
                .is_some_and(|t| t.ends_with("ResourceNotFoundException")),
            "{row}"
        );
    }
    let (_, body) = call(&state, "SearchVectors", search("ab", &json!({}))).await;
    assert_eq!(
        body["message"],
        "Value 'ab' at 'tableName' failed to satisfy constraint: \
         Member must have length greater than or equal to 3"
    );
}

/// A table ARN that passes the ARN rules goes on to the index name checks,
/// and a value that starts with `arn:` but has no ARN shape gets the ARN
/// frame (measured on DynamoDB on 2026-12-25).
#[tokio::test]
async fn an_arn_that_passes_goes_on_to_the_index_name() {
    let (state, account) = build_state().await;
    let arn = format!("arn:aws:dynamodb:us-east-1:{account}:table/abc");
    let rows = [
        (
            search(&arn, &json!({"IndexName": "bad idx"})),
            "Value 'bad idx' at 'indexName' failed to satisfy constraint: \
             Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
        ),
        (
            search(&arn, &json!({"IndexName": "ab"})),
            "1 validation error detected: Value at 'IndexName' failed to satisfy constraint: \
             Member must have length greater than or equal to 3",
        ),
        (
            search("arn:x:y", &json!({})),
            "Value 'arn:x:y' at 'tableName' failed to satisfy constraint: Valid ARN format is \
             'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
             where Resource name must have length less than or equal to 255, Resource name \
             must have length greater than or equal to 3, Resource name must satisfy regular \
             expression pattern: [a-zA-Z0-9_.-]+",
        ),
    ];
    for (request, expected) in rows {
        let (status, body) = call(&state, "SearchVectors", request.clone()).await;
        assert_eq!(status, 400, "{request}: {body}");
        assert_eq!(body["message"], expected, "{request}");
    }
}
