// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeStream` with a `ShardFilter`, against the answers measured in
//! us-east-1 on 2026-12-12 (each request twice, on an on-demand table keyed
//! on `pk` with a `NEW_AND_OLD_IMAGES` stream of four shards, none with a
//! parent, and on a stream ARN whose table does not exist):
//!
//! ```text
//! CHILD_SHARDS on the first or the last shard, also with Limit 1 or 101:
//! 200 {"StreamDescription":{...,"Shards":[],...}}
//! ShardFilter beside ExclusiveStartShardId, on the stream or on the missing one:
//! 400 {"__type":"com.amazon.coral.validate#ValidationException","message":"ShardFilter and ExclusiveStartShardId both should not be specified in the request."}
//! CHILD_SHARDS on a 28 to 65 character id the stream does not have:
//! 400 {"__type":"com.amazonaws.dynamodb.v20120810#ResourceNotFoundException","message":"Requested resource not found: Shard does not exist"}
//! a filter without ShardId: 500 {"__type":"com.amazonaws.dynamodb.v20120810#InternalServerError","message":"Internal server error"}
//! a filter without Type: 500 {"__type":"com.amazon.coral.service#InternalFailure"}
//! an empty StreamArn beside any of the member violations: 400 Invalid StreamArn
//! a ShardFilter that is a JSON array: 400 {"__type":"com.amazon.coral.service#SerializationException"}
//! ```
//!
//! The constraint sentences are quoted in the constants below.

use std::sync::Arc;

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use extenddb_core::types::{SequenceNumberRange, Shard};

use super::super::handle_describe_stream;
use super::{WITH_EXCLUSIVE_START, children_of, read_page, stream_shards};
use crate::OperationContext;
use crate::partiql::test_context::context;

const MISSING: &str =
    "arn:aws:dynamodb:us-east-1:000000000000:table/Missing/stream/2026-10-22T00:00:00.000";
const UNKNOWN_ID: &str = "shardId-00000001797083276211-00000000";

const SHARD_ID_SHORT: &str = "1 validation error detected: Value at 'shardFilter.shardId' \
     failed to satisfy constraint: Member must have length greater than or equal to 28";
const SHARD_ID_LONG: &str = "1 validation error detected: Value at 'shardFilter.shardId' \
     failed to satisfy constraint: Member must have length less than or equal to 65";
const TYPE_ENUM: &str = "1 validation error detected: Value at 'shardFilter.type' failed to \
     satisfy constraint: Member must satisfy enum value set: [CHILD_SHARDS]";
const LIMIT_BELOW_ONE: &str = "1 validation error detected: Value at 'limit' failed to satisfy \
     constraint: Member must have value greater than or equal to 1";
const FOUR_CLAUSES: &str = "4 validation errors detected: Value at 'exclusiveStartShardId' \
     failed to satisfy constraint: Member must have length greater than or equal to 28; Value \
     at 'shardFilter.shardId' failed to satisfy constraint: Member must have length greater \
     than or equal to 28; Value at 'shardFilter.type' failed to satisfy constraint: Member \
     must satisfy enum value set: [CHILD_SHARDS]; Value at 'limit' failed to satisfy \
     constraint: Member must have value greater than or equal to 1";
const SHARD_NOT_FOUND: &str = "Requested resource not found: Shard does not exist";

/// The answer a row expects.
enum Answer {
    Invalid(&'static str),
    ShardNotFound,
    StreamNotFound,
    /// HTTP 500 `InternalServerError` "Internal server error".
    ServerError,
    /// HTTP 500 `InternalFailure` with no message.
    InternalFailure,
    /// `SerializationException` with no message.
    Unreadable,
    /// Served, with these shard ids and no `LastEvaluatedShardId`.
    Shards(Vec<String>),
}

/// The test context over a migrated in-memory engine holding the table
/// `Orders` with a stream. Returns the context, the stream's ARN and its
/// shard ids in order.
async fn context_with_stream() -> (OperationContext, String, Vec<String>) {
    let (ctx, _, arn, ids) = context_with_engine().await;
    (ctx, arn, ids)
}

/// [`context_with_stream`], with the engine itself, for a test that adds
/// shard rows.
async fn context_with_engine() -> (
    OperationContext,
    Arc<extenddb_storage_sqlite::SqliteEngine>,
    String,
    Vec<String>,
) {
    let mut ctx = context(None).await;
    let storage = Arc::new(
        extenddb_storage_sqlite::SqliteEngine::new_in_memory("us-east-1", &ctx.account_id, 409_600)
            .await
            .expect("a migrated in-memory engine opens"),
    );
    ctx.storage = storage.clone();
    let created = crate::handle_create_table(
        json!({
            "TableName": "Orders",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"}
        }),
        &ctx,
    )
    .await
    .expect("the table is created");
    let arn = created["TableDescription"]["LatestStreamArn"]
        .as_str()
        .expect("the table has a stream")
        .to_owned();
    let all = handle_describe_stream(json!({"StreamArn": arn}), &ctx)
        .await
        .expect("the stream is described");
    let ids = shard_ids(&all);
    (ctx, storage, arn, ids)
}

fn shard_ids(answer: &Value) -> Vec<String> {
    answer["StreamDescription"]["Shards"]
        .as_array()
        .expect("a Shards list")
        .iter()
        .map(|s| s["ShardId"].as_str().expect("a ShardId").to_owned())
        .collect()
}

fn child_shards(shard_id: &str) -> Value {
    json!({"Type": "CHILD_SHARDS", "ShardId": shard_id})
}

#[tokio::test]
async fn describe_stream_reads_the_shard_filter_as_the_service_does() {
    let (ctx, arn, ids) = context_with_stream().await;
    assert_eq!(ids.len(), 4, "the stream has four shards");
    let (first, last) = (ids[0].as_str(), ids[3].as_str());
    let none = || Answer::Shards(Vec::new());
    let rows: Vec<(Value, Answer)> = vec![
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(last)}),
            none(),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(first)}),
            none(),
        ),
        (
            json!({"StreamArn": arn, "Limit": 1, "ShardFilter": child_shards(last)}),
            none(),
        ),
        (
            json!({"StreamArn": arn, "Limit": 101, "ShardFilter": child_shards(last)}),
            none(),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": "CHILD_SHARDS", "ShardId": last, "Other": 1}}),
            none(),
        ),
        (
            json!({"StreamArn": arn, "ExclusiveStartShardId": first, "ShardFilter": child_shards(first)}),
            Answer::Invalid(WITH_EXCLUSIVE_START),
        ),
        (
            json!({"StreamArn": arn, "Limit": 1, "ExclusiveStartShardId": first, "ShardFilter": child_shards(last)}),
            Answer::Invalid(WITH_EXCLUSIVE_START),
        ),
        (
            json!({"StreamArn": arn, "Limit": 101, "ExclusiveStartShardId": first, "ShardFilter": child_shards(first)}),
            Answer::Invalid(WITH_EXCLUSIVE_START),
        ),
        (
            json!({"StreamArn": MISSING, "ExclusiveStartShardId": first, "ShardFilter": child_shards(first)}),
            Answer::Invalid(WITH_EXCLUSIVE_START),
        ),
        (
            json!({"StreamArn": arn, "ExclusiveStartShardId": first, "ShardFilter": {"Type": "CHILD_SHARDS"}}),
            Answer::Invalid(WITH_EXCLUSIVE_START),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(UNKNOWN_ID)}),
            Answer::ShardNotFound,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(&"x".repeat(28))}),
            Answer::ShardNotFound,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(&"s".repeat(65))}),
            Answer::ShardNotFound,
        ),
        // The bound counts characters, not bytes: 27 is one short, 27 emoji
        // (108 bytes) are short too, and 30 emoji (120 bytes) are in range.
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(&"x".repeat(27))}),
            Answer::Invalid(SHARD_ID_SHORT),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(&"\u{1F600}".repeat(27))}),
            Answer::Invalid(SHARD_ID_SHORT),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(&"\u{1F600}".repeat(30))}),
            Answer::ShardNotFound,
        ),
        (
            json!({"StreamArn": arn, "Limit": 101, "ShardFilter": child_shards(UNKNOWN_ID)}),
            Answer::ShardNotFound,
        ),
        (
            json!({"StreamArn": MISSING, "ShardFilter": child_shards(UNKNOWN_ID)}),
            Answer::StreamNotFound,
        ),
        (
            json!({"StreamArn": MISSING, "Limit": 101, "ShardFilter": child_shards(first)}),
            Answer::StreamNotFound,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards("abc")}),
            Answer::Invalid(SHARD_ID_SHORT),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards("")}),
            Answer::Invalid(SHARD_ID_SHORT),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": child_shards(&"s".repeat(66))}),
            Answer::Invalid(SHARD_ID_LONG),
        ),
        (
            json!({"StreamArn": arn, "ExclusiveStartShardId": first, "ShardFilter": child_shards("abc")}),
            Answer::Invalid(SHARD_ID_SHORT),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"ShardId": "abc"}}),
            Answer::Invalid(SHARD_ID_SHORT),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": "PARENT_SHARDS", "ShardId": first}}),
            Answer::Invalid(TYPE_ENUM),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": "child_shards", "ShardId": first}}),
            Answer::Invalid(TYPE_ENUM),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": "", "ShardId": first}}),
            Answer::Invalid(TYPE_ENUM),
        ),
        (
            json!({"StreamArn": MISSING, "ShardFilter": {"Type": "PARENT_SHARDS", "ShardId": first}}),
            Answer::Invalid(TYPE_ENUM),
        ),
        (
            json!({"StreamArn": arn, "Limit": 0, "ShardFilter": child_shards(last)}),
            Answer::Invalid(LIMIT_BELOW_ONE),
        ),
        (
            json!({"StreamArn": arn, "Limit": 0, "ShardFilter": {"ShardId": first}}),
            Answer::Invalid(LIMIT_BELOW_ONE),
        ),
        (
            json!({"StreamArn": arn, "Limit": 0, "ExclusiveStartShardId": "abc", "ShardFilter": {"Type": "X", "ShardId": "abc"}}),
            Answer::Invalid(FOUR_CLAUSES),
        ),
        (
            json!({"StreamArn": "arn:bad", "ExclusiveStartShardId": first, "ShardFilter": child_shards(first)}),
            Answer::Invalid("Invalid StreamArn"),
        ),
        (
            json!({"StreamArn": "", "ShardFilter": child_shards("abc")}),
            Answer::Invalid("Invalid StreamArn"),
        ),
        (
            json!({"StreamArn": "", "ShardFilter": {"Type": "X", "ShardId": first}}),
            Answer::Invalid("Invalid StreamArn"),
        ),
        (
            json!({"StreamArn": "", "Limit": 0, "ShardFilter": child_shards(first)}),
            Answer::Invalid("Invalid StreamArn"),
        ),
        (
            json!({"StreamArn": "", "Limit": 0}),
            Answer::Invalid("Invalid StreamArn"),
        ),
        (
            json!({"StreamArn": "", "ExclusiveStartShardId": "short"}),
            Answer::Invalid("Invalid StreamArn"),
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": ["CHILD_SHARDS", first]}),
            Answer::Unreadable,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": []}),
            Answer::Unreadable,
        ),
        (
            json!({"StreamArn": "", "ShardFilter": []}),
            Answer::Unreadable,
        ),
        (
            json!({"StreamArn": arn, "ExclusiveStartShardId": first, "ShardFilter": ["CHILD_SHARDS", first]}),
            Answer::Unreadable,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"ShardId": first}}),
            Answer::InternalFailure,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": null, "ShardId": first}}),
            Answer::InternalFailure,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {}}),
            Answer::InternalFailure,
        ),
        (
            json!({"StreamArn": arn, "ExclusiveStartShardId": first, "ShardFilter": {"ShardId": first}}),
            Answer::InternalFailure,
        ),
        (
            json!({"StreamArn": MISSING, "ShardFilter": {"ShardId": first}}),
            Answer::InternalFailure,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": "CHILD_SHARDS"}}),
            Answer::ServerError,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": {"Type": "CHILD_SHARDS", "ShardId": null}}),
            Answer::ServerError,
        ),
        (
            json!({"StreamArn": arn, "Limit": 101, "ShardFilter": {"Type": "CHILD_SHARDS"}}),
            Answer::ServerError,
        ),
        (
            json!({"StreamArn": MISSING, "ShardFilter": {"Type": "CHILD_SHARDS"}}),
            Answer::StreamNotFound,
        ),
        (
            json!({"StreamArn": arn, "ShardFilter": null}),
            Answer::Shards(ids.clone()),
        ),
        (
            json!({"StreamArn": arn, "ExclusiveStartShardId": first, "ShardFilter": null}),
            Answer::Shards(ids[1..].to_vec()),
        ),
    ];
    for (body, expected) in rows {
        let row = body.to_string();
        let stream = body["StreamArn"].as_str().unwrap_or_default().to_owned();
        let answer = handle_describe_stream(body, &ctx).await;
        match (answer, expected) {
            (Err(DynamoDbError::ValidationException(m)), Answer::Invalid(e)) => {
                assert_eq!(m, e, "{row}");
            }
            (Err(DynamoDbError::ResourceNotFoundException(m)), Answer::ShardNotFound) => {
                assert_eq!(m, SHARD_NOT_FOUND, "{row}");
            }
            (Err(DynamoDbError::ResourceNotFoundException(m)), Answer::StreamNotFound) => {
                assert_eq!(
                    m,
                    format!("Requested resource not found: Stream: {stream} not found"),
                    "{row}"
                );
            }
            (Err(DynamoDbError::InternalFailure), Answer::InternalFailure) => {}
            (Err(DynamoDbError::SerializationException(m)), Answer::Unreadable) => {
                assert_eq!(m, "", "{row}");
            }
            (Err(DynamoDbError::InternalServerError(m)), Answer::ServerError) => {
                assert_eq!(m, "Internal server error", "{row}");
            }
            (Ok(v), Answer::Shards(expected)) => {
                assert_eq!(shard_ids(&v), expected, "{row}");
                assert!(
                    v["StreamDescription"].get("LastEvaluatedShardId").is_none(),
                    "{row}"
                );
            }
            (other, _) => panic!("{row}: got {other:?}"),
        }
    }
}

fn shard(id: &str, parent: Option<&str>) -> Shard {
    Shard {
        shard_id: id.to_owned(),
        parent_shard_id: parent.map(str::to_owned),
        sequence_number_range: SequenceNumberRange {
            starting_sequence_number: "0".repeat(21),
            ending_sequence_number: None,
        },
    }
}

/// The selection on a stream where shard `a` has the children `c` and `d`
/// and `c` has the child `e`, which no ExtendDB backend writes.
#[test]
fn a_filter_keeps_only_the_children_of_the_named_shard() {
    let shards = vec![
        shard("a", None),
        shard("b", None),
        shard("c", Some("a")),
        shard("d", Some("a")),
        shard("e", Some("c")),
    ];
    let ids = |parent: &str| -> Vec<String> {
        children_of(shards.clone(), parent)
            .expect("the shard is the stream's")
            .into_iter()
            .map(|s| s.shard_id)
            .collect()
    };
    assert_eq!(ids("a"), ["c", "d"]);
    assert_eq!(ids("c"), ["e"]);
    for leaf in ["b", "d", "e"] {
        assert!(ids(leaf).is_empty(), "{leaf}");
    }
    match children_of(shards.clone(), "z") {
        Err(DynamoDbError::ResourceNotFoundException(m)) => assert_eq!(m, SHARD_NOT_FOUND),
        other => panic!("{other:?}"),
    }
}

/// The shards are read page by page to the last, so a stream whose shards
/// take more than one page is filtered over every shard.
#[tokio::test]
async fn every_page_of_shards_is_read() {
    let (ctx, arn, ids) = context_with_stream().await;
    for page_limit in [1, 3, 100, i64::MAX] {
        let storage = ctx.storage.as_ref();
        let account_id: &str = &ctx.account_id;
        let (desc, shards) = stream_shards(&arn, |start| {
            read_page(storage, account_id, &arn, page_limit, start)
        })
        .await
        .expect("the stream is read");
        let read: Vec<String> = shards.into_iter().map(|s| s.shard_id).collect();
        assert_eq!(read, ids, "page {page_limit:?}");
        assert!(
            desc.last_evaluated_shard_id.is_none(),
            "page {page_limit:?}"
        );
    }
}

/// The served answer on a stream with children. Shard 1 has the children 4
/// and 5, shard 4 has the child 6, and shard 2 has the child 7 (ids are the
/// stream's own ids with the two-digit index changed).
#[tokio::test]
async fn describe_stream_serves_the_children_of_the_named_shard() {
    let (ctx, storage, arn, ids) = context_with_engine().await;
    let id = |index: usize| format!("{}{index:02}", &ids[0][..ids[0].len() - 2]);
    for (child, parent) in [(4, 1), (5, 1), (6, 4), (7, 2)] {
        storage
            .insert_child_shard_for_tests(&ids[0], &id(child), &id(parent))
            .await
            .expect("the child row is written");
    }
    let all = handle_describe_stream(json!({"StreamArn": arn}), &ctx)
        .await
        .expect("the stream is described");
    assert_eq!(shard_ids(&all), (0..8).map(id).collect::<Vec<_>>());
    let shards = all["StreamDescription"]["Shards"]
        .as_array()
        .expect("a Shards list");
    assert!(
        shards
            .iter()
            .all(|s| s["SequenceNumberRange"]["StartingSequenceNumber"] == "100010000000000000000"),
        "{all}"
    );
    let rows: [(usize, Vec<usize>); 8] = [
        (1, vec![4, 5]),
        (4, vec![6]),
        (2, vec![7]),
        (0, vec![]),
        (3, vec![]),
        (5, vec![]),
        (6, vec![]),
        (7, vec![]),
    ];
    for (parent, children) in rows {
        let expected: Vec<String> = children.into_iter().map(id).collect();
        for limit in [None, Some(1), Some(101)] {
            let mut body = json!({"StreamArn": arn, "ShardFilter": child_shards(&id(parent))});
            if let Some(limit) = limit {
                body["Limit"] = json!(limit);
            }
            let row = body.to_string();
            let answer = handle_describe_stream(body, &ctx).await.expect(&row);
            assert_eq!(shard_ids(&answer), expected, "{row}");
            let desc = &answer["StreamDescription"];
            assert!(desc.get("LastEvaluatedShardId").is_none(), "{row}");
            let parents: Vec<&Value> = desc["Shards"]
                .as_array()
                .expect("a Shards list")
                .iter()
                .map(|s| &s["ParentShardId"])
                .collect();
            assert!(parents.iter().all(|p| *p == &json!(id(parent))), "{row}");
            // A child copies its sibling's stored start of zero.
            for s in desc["Shards"].as_array().expect("a Shards list") {
                let start = &s["SequenceNumberRange"]["StartingSequenceNumber"];
                assert_eq!(start, "100010000000000000000", "{row}");
            }
        }
    }
}

/// A backend whose `LastEvaluatedShardId` does not move forward, the same
/// cursor again or an earlier one, ends the read with HTTP 500 instead of
/// reading pages again.
#[tokio::test]
async fn a_cursor_that_does_not_advance_ends_the_read() {
    let (ctx, arn, ids) = context_with_stream().await;
    let storage = ctx.storage.as_ref();
    let account_id: &str = &ctx.account_id;
    let arn: &str = &arn;
    let cases = [
        ("the same cursor", vec![ids[1].clone(), ids[1].clone()]),
        (
            "the same first cursor",
            vec![ids[0].clone(), ids[0].clone()],
        ),
        ("an earlier cursor", vec![ids[2].clone(), ids[0].clone()]),
    ];
    for (case, cursors) in cases {
        let mut calls = 0;
        let answer = stream_shards(arn, |start| {
            calls += 1;
            assert!(calls <= 3, "{case}: the read did not end");
            let cursor = cursors[calls - 1].clone();
            async move {
                let mut page = read_page(storage, account_id, arn, 1, start).await?;
                page.last_evaluated_shard_id = Some(cursor);
                Ok(page)
            }
        })
        .await;
        match answer {
            Err(DynamoDbError::InternalServerError(m)) => assert_eq!(m, "Internal server error"),
            other => panic!("{case}: {other:?}"),
        }
        assert_eq!(calls, 2, "{case}");
    }
}
