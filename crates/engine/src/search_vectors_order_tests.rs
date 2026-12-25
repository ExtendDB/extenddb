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
//! combined size check answers ahead of a missing table too. A search of an
//! index that reports `Backfilling` true answers the backfilling refusal.

use std::time::Duration;

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use tempfile::TempDir;

use crate::OperationContext;
use crate::test_context::catalog_context;

/// A table "tbl" with a four-dimension vector index "vix" whose HASH element
/// is `Country`, once the index serves searches.
pub(super) async fn table(ctx: &OperationContext) {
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
    let ctx = catalog_context(&dir).await;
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
    let ctx = catalog_context(&dir).await;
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
    let ctx = catalog_context(&dir).await;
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
    let ctx = catalog_context(&dir).await;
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

/// With the body as received, a missing member's answer ends with the line
/// and byte column of the closing brace. Each row is the service's answer to
/// the same bytes (measured on 2026-12-24 in us-east-1, twice each), except
/// the last row. That row pins ExtendDB's own text for a body with a repeated
/// member: the service answers ``duplicate field `IndexName` at line 1 column
/// 56`` there, which is #1690.
#[tokio::test]
async fn a_missing_member_names_the_position_of_the_closing_brace() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let t = r#""TableName": "missing""#;
    let i = r#""IndexName": "vix""#;
    let v = r#""SearchVector": [{"N": "1"}, {"N": "1"}, {"N": "1"}, {"N": "1"}]"#;
    let k = r#""TopK": 5"#;
    let rows = [
        (
            format!("{{{t}, {i}, {v}}}"),
            "missing field `TopK` at line 1 column 110",
        ),
        (
            format!("{{\n  {t},\n  {i},\n  {v}\n}}"),
            "missing field `TopK` at line 5 column 1",
        ),
        (
            format!("{{\r\n  {t},\r\n  {i}\r\n}}"),
            "missing field `SearchVector` at line 4 column 1",
        ),
        (
            format!("{{\t{t},\t{i},\t{v}\t}}"),
            "missing field `TopK` at line 1 column 112",
        ),
        (
            format!("  \n {{{t}, {i}, {v}}}  \n"),
            "missing field `TopK` at line 2 column 111",
        ),
        (
            format!("{{{t}, {v}, {k}     }}"),
            "missing field `IndexName` at line 1 column 106",
        ),
        (
            format!("{{{t}, \"IndexName\": \"v\u{e9}\u{e9}\u{e9}\u{4e2d}\", {v}}}"),
            "missing field `TopK` at line 1 column 117",
        ),
        (
            format!("{{{t},\n{i}, {v}}}"),
            "missing field `TopK` at line 2 column 85",
        ),
        (
            format!(r#"{{{i}, {v}, {k}, "Foo": {{"a": [1, 2]}}}}"#),
            "missing field `TableName` at line 1 column 119",
        ),
        (
            "{}".to_owned(),
            "missing field `IndexName` at line 1 column 2",
        ),
        (
            "{\n}".to_owned(),
            "missing field `IndexName` at line 2 column 1",
        ),
        (format!("{{{t}, {i}, {i}, {v}}}"), "missing field `TopK`"),
    ];
    for (text, expected) in rows {
        let body: Value = serde_json::from_str(&text).unwrap();
        let refused = match crate::check_search_vectors_request(
            &body,
            text.as_bytes(),
            &ctx.storage,
            &ctx.account_id,
            &ctx.limits,
        )
        .await
        {
            Ok(_) => panic!("{text:?} was accepted"),
            Err(e) => e,
        };
        assert!(validation(expected)(&refused), "{text:?}: {refused:?}");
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
    let ctx = catalog_context(&dir).await;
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

    // A wrong-typed member (written before or after `ReturnConsumedCapacity`)
    // and a `TopK` of 0 answer ahead of the enum refusal, as the service does
    // (measured in the review of #1842). The other faults in the body follow
    // the same order here; they were not measured on the service.
    // The service names `i32` where `TopK` is read as `i64` here, and adds a
    // position; both are #1690, so the check stops before the type name.
    for (member, wrong, text) in [
        ("TopK", json!("x"), "invalid type: string \"x\", expected i"),
        (
            "TableName",
            json!(5),
            "invalid type: integer `5`, expected a string",
        ),
    ] {
        for first in [true, false] {
            let mut typed = request("missing", 4, us(), None);
            typed[member] = wrong.clone();
            let mut members = serde_json::Map::new();
            if first {
                members.insert("ReturnConsumedCapacity".into(), json!("BAD"));
            }
            members.extend(typed.as_object().unwrap().clone());
            members.insert("ReturnConsumedCapacity".into(), json!("BAD"));
            let body = Value::Object(members);
            let refused = answer(&ctx, body.clone()).await;
            assert!(
                matches!(&refused, DynamoDbError::SerializationException(m) if m.contains(text)),
                "{member} {wrong} first={first}: {refused:?}"
            );
            assert!(!crate::search_vectors_lacks_required_member(&body));
        }
    }
    let mut zero = request("missing", 4, us(), None);
    zero["TopK"] = json!(0);
    zero["ReturnConsumedCapacity"] = json!("BAD");
    let refused = answer(&ctx, zero).await;
    assert!(
        matches!(&refused, DynamoDbError::ValidationException(m)
            if m.contains("Value at 'TopK'") && !m.contains("returnConsumedCapacity")),
        "{refused:?}"
    );

    let mut wrong_type = request("missing", 4, us(), None);
    wrong_type.as_object_mut().unwrap().remove("TopK");
    wrong_type["ReturnConsumedCapacity"] = json!(5);
    let refused = answer(&ctx, wrong_type.clone()).await;
    assert!(
        matches!(refused, DynamoDbError::SerializationException(_)),
        "{refused:?}"
    );
    assert!(crate::search_vectors_lacks_required_member(&wrong_type));

    // `null` reads as a left-out member, as the service does (measured in
    // the review of #1842): a complete body goes on to the table lookup, a
    // missing member is named, and a `TopK` of 0 answers the `TopK` error.
    for missing in [Some("TopK"), Some("TableName")] {
        let mut null = request("missing", 4, us(), None);
        if let Some(member) = missing {
            null.as_object_mut().unwrap().remove(member);
        }
        null["ReturnConsumedCapacity"] = Value::Null;
        let refused = answer(&ctx, null.clone()).await;
        assert!(
            matches!(&refused, DynamoDbError::ValidationException(m)
                if m.starts_with("missing field `")),
            "{missing:?}: {refused:?}"
        );
    }
    let mut null_complete = request("missing", 4, us(), None);
    null_complete["ReturnConsumedCapacity"] = Value::Null;
    let refused = answer(&ctx, null_complete).await;
    assert!(
        matches!(refused, DynamoDbError::ResourceNotFoundException(_)),
        "{refused:?}"
    );
    let mut null_with_zero = request("missing", 4, us(), None);
    null_with_zero["TopK"] = json!(0);
    null_with_zero["ReturnConsumedCapacity"] = Value::Null;
    let refused = answer(&ctx, null_with_zero).await;
    assert!(
        matches!(&refused, DynamoDbError::ValidationException(m) if m.contains("Value at 'TopK'")),
        "{refused:?}"
    );

    // Control: leaving the member out is not a fault.
    let absent = request("missing", 4, us(), None);
    assert!(absent.get("ReturnConsumedCapacity").is_none());
    let answered = answer(&ctx, absent).await;
    assert!(
        !matches!(answered, DynamoDbError::SerializationException(_)),
        "{answered:?}"
    );
}

/// The `ReturnConsumedCapacity` enum error answers after the type errors, the
/// `IndexName` length, the `SearchVector` length and a `TopK` below 1, and
/// before a `TopK` above 100, the `SearchVector` element types and the
/// expression checks (measured in the review of #1842, us-east-1, twice
/// each). Each row has the bad value beside the other fault; the same body
/// with a valid value answers that other fault.
#[tokio::test]
async fn a_bad_return_consumed_capacity_answers_before_the_later_checks() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let enum_error = |e: &DynamoDbError| {
        matches!(e, DynamoDbError::ValidationException(m)
            if m.contains("Value 'BAD' at 'returnConsumedCapacity'")
                || m.contains("Value 'total' at 'returnConsumedCapacity'"))
    };
    let rows: Vec<(&str, Value, &str)> = vec![
        (
            "TopK 101",
            json!({"TopK": 101}),
            "Provided TopK value '101'",
        ),
        (
            "an N that is not a number",
            json!({"SearchVector": [{"N": "abc"}, {"N": "1"}, {"N": "1"}, {"N": "1"}]}),
            "Search vector contains invalid values",
        ),
        (
            "an S element",
            json!({"SearchVector": [{"S": "x"}, {"N": "1"}, {"N": "1"}, {"N": "1"}]}),
            "Search vector contains invalid values",
        ),
        (
            "a condition that does not parse",
            json!({"SearchConditionExpression": "a = = b"}),
            "Invalid SearchConditionExpression",
        ),
        (
            "an unused value",
            json!({"ExpressionAttributeValues": {":us": {"S": "US"}, ":x": {"S": "x"}}}),
            // The extended grammar names the unused key; the equality-only
            // grammar answers the message without it.
            if cfg!(feature = "search-inequality-filters") {
                ":x"
            } else {
                "Value provided in ExpressionAttributeValues unused in expressions"
            },
        ),
        (
            "an unused name",
            json!({"ExpressionAttributeNames": {"#u": "Country"}}),
            "#u",
        ),
        (
            "an undefined name",
            json!({"SearchConditionExpression": "#n = :us"}),
            "#n",
        ),
        (
            "a projection that does not parse",
            json!({"ProjectionExpression": "a,,b"}),
            "Invalid ProjectionExpression",
        ),
    ];
    // Every row is checked before the test fails, so a change that moves
    // one check lists each body it moves.
    let mut wrong = Vec::new();
    for (label, changes, other) in rows {
        for value in ["BAD", "total"] {
            for first in [true, false] {
                let mut other_fault = request("missing", 4, us(), None);
                for (k, v) in changes.as_object().unwrap() {
                    other_fault[k] = v.clone();
                }
                let valid = answer(&ctx, other_fault.clone()).await;
                assert!(
                    matches!(&valid, DynamoDbError::ValidationException(m) if m.contains(other)),
                    "{label} alone: {valid:?}"
                );
                let mut members = serde_json::Map::new();
                if first {
                    members.insert("ReturnConsumedCapacity".into(), json!(value));
                }
                members.extend(other_fault.as_object().unwrap().clone());
                members.insert("ReturnConsumedCapacity".into(), json!(value));
                let refused = answer(&ctx, Value::Object(members)).await;
                if !enum_error(&refused) {
                    wrong.push(format!("{label} {value} first={first}: {refused:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));

    // Faults that answer before the enum error: the index name length, a
    // search vector of `[]` and a `TopK` of -1.
    for changes in [
        json!({"IndexName": "ab"}),
        json!({"SearchVector": []}),
        json!({"TopK": -1}),
    ] {
        let mut body = request("missing", 4, us(), None);
        for (k, v) in changes.as_object().unwrap() {
            body[k] = v.clone();
        }
        body["ReturnConsumedCapacity"] = json!("BAD");
        let refused = answer(&ctx, body).await;
        assert!(!enum_error(&refused), "{changes}: {refused:?}");
    }
}

/// A search of a vector index that `UpdateTable` adds, once the index reports
/// `Backfilling` true, answers `ValidationException` "Cannot search
/// backfilling vector index: vix" (measured in us-east-1 on 2026-12-16). The
/// phase lasts `vector_index_min_creating_ms` (1 s by default) here.
#[tokio::test]
async fn a_search_of_a_backfilling_index_names_the_backfill() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    crate::handle_create_table(
        json!({
            "TableName": "tbl",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "id", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "id", "AttributeType": "S"}]
        }),
        &ctx,
    )
    .await
    .expect("CreateTable");
    crate::handle_update_table(
        json!({"TableName": "tbl", "VectorIndexUpdates": [{"Create": {
            "IndexName": "vix",
            "Dimensions": 4,
            "DistanceFunction": "COSINE",
            "VectorAttribute": {"AttributeName": "emb"},
            "Projection": {"ProjectionType": "ALL"}
        }}]}),
        &ctx,
    )
    .await
    .expect("UpdateTable");
    let describe = json!({"TableName": "tbl"});
    for _ in 0..100 {
        let table = crate::handle_describe_table(describe.clone(), &ctx)
            .await
            .expect("DescribeTable");
        if table["Table"]["VectorIndexes"][0]["Backfilling"] == json!(true) {
            let mut search = request("tbl", 4, None, None);
            search
                .as_object_mut()
                .unwrap()
                .remove("SearchConditionExpression");
            let refused = answer(&ctx, search).await;
            assert!(
                validation("Cannot search backfilling vector index: vix")(&refused),
                "{refused:?}"
            );
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the vector index did not report Backfilling true");
}
