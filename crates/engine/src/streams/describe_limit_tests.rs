// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeStream` refuses a `Limit` below 1 together with the other member
//! constraints before it looks the stream up, and a `Limit` above 100 only
//! after it has found the stream.
//!
//! Measured in us-east-1 with the SDK's own parameter validation switched
//! off, so the requests reached the service. On 2026-10-22, on an existing
//! stream:
//!
//! ```text
//! Limit 0 and Limit -1:
//! 400 {"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1"}
//! Limit 101 and Limit 1000:
//! 400 {"__type":"com.amazon.coral.validate#ValidationException","message":"One or more parameter values were invalid: Limit cannot be greater than the maximum: 100"}
//! ```
//!
//! On 2026-11-25, each request twice, on a stream of a table that does not
//! exist: Limit 0 and -1 got the first body above; Limit 1, 101 and 1000, and
//! Limit 101 with a 36-character `ExclusiveStartShardId`, got 400
//! `ResourceNotFoundException` "Requested resource not found: Stream: <arn>
//! not found"; Limit 0 with a 13-character `ExclusiveStartShardId` got the
//! two clauses in one message ([`SHORT_START_AND_BELOW_ONE`]); Limit 101 with
//! that start got the start clause alone ([`SHORT_START`]).
//!
//! On 2026-12-25, each request twice, on that stream and on a missing one:
//! an `ExclusiveStartShardId` of 66, 78 or 1000 characters, or of 66 U+1F600,
//! got [`LONG_START`] with no `Limit` or a `Limit` of 1 or 101, beside a
//! valid `ShardFilter` or none; with Limit 0 it got
//! [`LONG_START_AND_BELOW_ONE`]. Beside a `ShardFilter` `ShardId` of 5
//! characters it got [`LONG_START_AND_SHORT_FILTER_ID`]. An empty or absent
//! `StreamArn` got `Invalid StreamArn` first. One of 65
//! characters, 65 U+1F600 or 33 U+1F600 (66 UTF-16 units) was looked up: 200
//! on the stream, `ResourceNotFoundException` on the missing one. The bound
//! counts characters. With a `ShardFilter` of `Type` "x" and a 66-character
//! `ShardId` and Limit 0 it got [`LONG_START_FILTER_AND_BELOW_ONE`].
//!
//! A stream from before v0.1.14 on a table whose name is over 40 characters
//! (44 for v0.1.0 to v0.1.3)
//! has shard ids over 65 characters, and DescribeStream returns them as
//! `LastEvaluatedShardId`. Such an id is looked up and passes when it is a
//! shard of the stream ([`super::start_over_max`]); DynamoDB has no shard id
//! that long, so it has no answer to compare.
//!
//! The tests run the handler on the engine's test context over a migrated
//! in-memory engine, so a request that reaches storage for a missing stream
//! gets `ResourceNotFoundException`.

use std::sync::Arc;

use serde_json::json;

use extenddb_core::error::DynamoDbError;
use extenddb_storage::BoxedFuture as BoxFuture;
use extenddb_storage::error::StorageError;
use extenddb_storage::{StreamEngine, StreamListResult, StreamRecordsResult};

use super::handle_describe_stream;
use crate::OperationContext;

const MISSING: &str =
    "arn:aws:dynamodb:us-east-1:000000000000:table/Missing/stream/2026-10-22T00:00:00.000";
const SHORT_ID: &str = "shardId-short";
const VALID_ID: &str = "shardId-00000001700000000000-00000000";
const ID_65: &str = "shardId-000000000000000000000000000000000000000000000000000000000";
const ID_66: &str = "shardId-0000000000000000000000000000000000000000000000000000000000";

const BELOW_ONE: &str = "1 validation error detected: Value at 'limit' failed to satisfy \
                         constraint: Member must have value greater than or equal to 1";
const ABOVE_MAX: &str =
    "One or more parameter values were invalid: Limit cannot be greater than the maximum: 100";
const SHORT_START: &str = "1 validation error detected: Value at 'exclusiveStartShardId' \
                           failed to satisfy constraint: Member must have length greater \
                           than or equal to 28";
const SHORT_START_AND_BELOW_ONE: &str = "2 validation errors detected: Value at \
     'exclusiveStartShardId' failed to satisfy constraint: Member must have length greater \
     than or equal to 28; Value at 'limit' failed to satisfy constraint: Member must have \
     value greater than or equal to 1";

const LONG_START: &str = "1 validation error detected: Value at 'exclusiveStartShardId' \
                          failed to satisfy constraint: Member must have length less than \
                          or equal to 65";
const LONG_START_AND_BELOW_ONE: &str = "2 validation errors detected: Value at \
     'exclusiveStartShardId' failed to satisfy constraint: Member must have length less than \
     or equal to 65; Value at 'limit' failed to satisfy constraint: Member must have value \
     greater than or equal to 1";
const LONG_START_FILTER_AND_BELOW_ONE: &str = "4 validation errors detected: Value at \
     'exclusiveStartShardId' failed to satisfy constraint: Member must have length less than \
     or equal to 65; Value at 'shardFilter.shardId' failed to satisfy constraint: Member must \
     have length less than or equal to 65; Value at 'shardFilter.type' failed to satisfy \
     constraint: Member must satisfy enum value set: [CHILD_SHARDS]; Value at 'limit' failed \
     to satisfy constraint: Member must have value greater than or equal to 1";

const LONG_START_AND_SHORT_FILTER_ID: &str = "2 validation errors detected: Value at \
     'exclusiveStartShardId' failed to satisfy constraint: Member must have length less than \
     or equal to 65; Value at 'shardFilter.shardId' failed to satisfy constraint: Member must \
     have length greater than or equal to 28";

/// The answer a row expects.
enum Answer {
    Refused(&'static str),
    NotFound,
    Served,
}

/// The test context over a migrated in-memory engine holding the table
/// `Orders` with a stream. Returns the context and the stream's ARN.
async fn context_with_stream() -> (OperationContext, String) {
    let (ctx, arn, _) = context_with_stream_named("Orders").await;
    (ctx, arn)
}

/// [`context_with_stream`] for the table `name`, and the engine under it.
async fn context_with_stream_named(
    name: &str,
) -> (
    OperationContext,
    String,
    Arc<extenddb_storage_sqlite::SqliteEngine>,
) {
    let mut ctx =
        crate::test_context::context_on(crate::test_context::memory_engine().await, "000000000000");
    let storage = Arc::new(
        extenddb_storage_sqlite::SqliteEngine::new_in_memory("us-east-1", &ctx.account_id, 409_600)
            .await
            .expect("a migrated in-memory engine opens"),
    );
    ctx.storage = storage.clone();
    let created = crate::handle_create_table(
        json!({
            "TableName": name,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}
        }),
        &ctx,
    )
    .await
    .expect("the table is created");
    let arn = created["TableDescription"]["LatestStreamArn"]
        .as_str()
        .expect("the table has a stream")
        .to_owned();
    (ctx, arn, storage)
}

#[tokio::test]
async fn describe_stream_checks_limit_where_the_service_does() {
    let (ctx, existing) = context_with_stream().await;
    let not_found = format!("Requested resource not found: Stream: {MISSING} not found");
    let emoji_65 = "\u{1F600}".repeat(65);
    let emoji_66 = "\u{1F600}".repeat(66);
    let emoji_33 = "\u{1F600}".repeat(33);
    let id_78 = format!("{ID_66}{}", "0".repeat(12));
    let rows: [(&str, i64, Option<&str>, Answer); 26] = [
        (existing.as_str(), 0, None, Answer::Refused(BELOW_ONE)),
        (existing.as_str(), -1, None, Answer::Refused(BELOW_ONE)),
        (existing.as_str(), 101, None, Answer::Refused(ABOVE_MAX)),
        (existing.as_str(), 1000, None, Answer::Refused(ABOVE_MAX)),
        (existing.as_str(), 1, None, Answer::Served),
        (existing.as_str(), 100, None, Answer::Served),
        (MISSING, 0, None, Answer::Refused(BELOW_ONE)),
        (MISSING, -1, None, Answer::Refused(BELOW_ONE)),
        (MISSING, 1, None, Answer::NotFound),
        (MISSING, 101, None, Answer::NotFound),
        (MISSING, 1000, None, Answer::NotFound),
        (
            MISSING,
            0,
            Some(SHORT_ID),
            Answer::Refused(SHORT_START_AND_BELOW_ONE),
        ),
        (MISSING, 101, Some(SHORT_ID), Answer::Refused(SHORT_START)),
        (MISSING, 101, Some(VALID_ID), Answer::NotFound),
        (MISSING, 1, Some(ID_65), Answer::NotFound),
        (MISSING, 1, Some(ID_66), Answer::Refused(LONG_START)),
        (MISSING, 1, Some(&id_78), Answer::Refused(LONG_START)),
        (MISSING, 101, Some(ID_66), Answer::Refused(LONG_START)),
        (
            MISSING,
            0,
            Some(ID_66),
            Answer::Refused(LONG_START_AND_BELOW_ONE),
        ),
        (MISSING, 1, Some(&emoji_65), Answer::NotFound),
        (MISSING, 1, Some(&emoji_33), Answer::NotFound),
        (MISSING, 1, Some(&emoji_66), Answer::Refused(LONG_START)),
        (existing.as_str(), 1, Some(ID_65), Answer::Served),
        (
            existing.as_str(),
            1,
            Some(ID_66),
            Answer::Refused(LONG_START),
        ),
        (
            existing.as_str(),
            101,
            Some(ID_66),
            Answer::Refused(LONG_START),
        ),
        (
            existing.as_str(),
            1,
            Some(&emoji_66),
            Answer::Refused(LONG_START),
        ),
    ];
    for (arn, limit, start, expected) in rows {
        let mut body = json!({"StreamArn": arn, "Limit": limit});
        if let Some(start) = start {
            body["ExclusiveStartShardId"] = json!(start);
        }
        let row = format!("{arn} Limit {limit} start {start:?}");
        let answer = handle_describe_stream(body, &ctx).await;
        match (answer, expected) {
            (Err(DynamoDbError::ValidationException(m)), Answer::Refused(e)) => {
                assert_eq!(m, e, "{row}");
            }
            (Err(DynamoDbError::ResourceNotFoundException(m)), Answer::NotFound) => {
                assert_eq!(m, not_found, "{row}");
            }
            (Ok(v), Answer::Served) => {
                assert_eq!(v["StreamDescription"]["StreamArn"], json!(arn), "{row}");
            }
            (other, _) => panic!("{row}: got {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_long_start_id_is_refused_before_the_shard_filter_checks() {
    let (ctx, existing) = context_with_stream().await;
    for arn in [MISSING, existing.as_str()] {
        let rows = [
            (
                json!({"StreamArn": arn, "ExclusiveStartShardId": ID_66,
                       "ShardFilter": {"Type": "CHILD_SHARDS", "ShardId": VALID_ID}}),
                LONG_START,
            ),
            (
                json!({"StreamArn": arn, "ExclusiveStartShardId": ID_66,
                       "ShardFilter": {"ShardId": VALID_ID}}),
                LONG_START,
            ),
            (
                json!({"StreamArn": arn, "ExclusiveStartShardId": ID_66, "Limit": 0,
                       "ShardFilter": {"Type": "x", "ShardId": ID_66}}),
                LONG_START_FILTER_AND_BELOW_ONE,
            ),
            (
                json!({"StreamArn": arn, "ExclusiveStartShardId": ID_66, "Limit": 1,
                       "ShardFilter": {"Type": "CHILD_SHARDS", "ShardId": "short"}}),
                LONG_START_AND_SHORT_FILTER_ID,
            ),
        ];
        for (body, expected) in rows {
            let row = body.to_string();
            match handle_describe_stream(body, &ctx).await {
                Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, expected, "{row}"),
                other => panic!("{row}: got {other:?}"),
            }
        }
    }
    // The StreamArn comes first (measured 2026-12-25, each twice).
    for body in [
        json!({"ExclusiveStartShardId": ID_66}),
        json!({"StreamArn": "", "ExclusiveStartShardId": ID_66}),
        json!({"ExclusiveStartShardId": ID_66, "Limit": 0}),
    ] {
        let row = body.to_string();
        match handle_describe_stream(body, &ctx).await {
            Err(DynamoDbError::ValidationException(m)) => {
                assert_eq!(m, "Invalid StreamArn", "{row}");
            }
            other => panic!("{row}: got {other:?}"),
        }
    }
}

/// A stream whose one shard has the id `known`, and whose lookups are counted.
struct OneShard {
    known: String,
    fault: bool,
    lookups: std::sync::atomic::AtomicUsize,
}

impl StreamEngine for OneShard {
    fn write_stream_record(
        &self,
        _: &str,
        _: &extenddb_core::types::StreamRecord,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        unreachable!()
    }
    fn get_stream_records(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: Option<&str>,
        _: i64,
    ) -> BoxFuture<'_, StreamRecordsResult> {
        unreachable!()
    }
    fn describe_stream(
        &self,
        _: &str,
        _: &extenddb_core::types::DescribeStreamInput,
    ) -> BoxFuture<'_, Result<extenddb_core::types::StreamDescription, StorageError>> {
        unreachable!()
    }
    fn list_streams(
        &self,
        _: &str,
        _: Option<&str>,
        _: i64,
        _: Option<&str>,
    ) -> BoxFuture<'_, StreamListResult> {
        unreachable!()
    }
    fn cleanup_expired_stream_records(&self, _: i64) -> BoxFuture<'_, Result<u64, StorageError>> {
        unreachable!()
    }
    fn assign_shard(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, Result<String, StorageError>> {
        unreachable!()
    }
    fn next_sequence_number(&self, _: &str) -> BoxFuture<'_, Result<String, StorageError>> {
        unreachable!()
    }
    fn validate_shard(
        &self,
        _: &str,
        _: &str,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        self.lookups
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let found = shard_id == self.known;
        let fault = self.fault;
        Box::pin(async move {
            if fault {
                Err(StorageError::Internal("disk".to_owned()))
            } else if found {
                Ok(None)
            } else {
                Err(extenddb_storage::util::shard_does_not_exist())
            }
        })
    }
    fn latest_sequence_number(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        unreachable!()
    }
    fn first_sequence_number_at_or_after(
        &self,
        _: &str,
        _: i64,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        unreachable!()
    }
}

/// A shard id as a release before v0.1.14 wrote it, on a table named with
/// 50 characters, is 75 characters long and is a page start the stream gave
/// out. It passes; another id of that length gets the clause, and an id within
/// the maximum is never looked up.
#[tokio::test]
async fn a_long_start_id_that_is_a_shard_of_the_stream_passes() {
    let legacy = format!("shardId-{}-{:016}", "t".repeat(50), 0);
    assert_eq!(legacy.chars().count(), 75);
    let other = format!("shardId-{}-{:016}", "t".repeat(50), 1);
    let streams = OneShard {
        known: legacy.clone(),
        fault: false,
        lookups: std::sync::atomic::AtomicUsize::new(0),
    };
    let check = |start: String| {
        let streams = &streams;
        async move {
            super::start_over_max(streams, "000000000000", MISSING, &start)
                .await
                .expect("the lookup answers")
        }
    };
    assert!(!check(legacy).await);
    assert!(check(other).await);
    assert_eq!(streams.lookups.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert!(!check(ID_65.to_owned()).await);
    assert!(!check(VALID_ID.to_owned()).await);
    assert_eq!(streams.lookups.load(std::sync::atomic::Ordering::SeqCst), 2);
}

/// A storage fault on the lookup of a long start id is the fault, not a
/// refusal of the id.
#[tokio::test]
async fn a_failed_lookup_of_a_long_start_id_is_not_a_refusal() {
    let streams = OneShard {
        known: String::new(),
        fault: true,
        lookups: std::sync::atomic::AtomicUsize::new(0),
    };
    let long = format!("shardId-{}-{:016}", "t".repeat(50), 0);
    let answer = super::start_over_max(&streams, "000000000000", MISSING, &long).await;
    assert!(
        matches!(answer, Err(DynamoDbError::InternalServerError(_))),
        "{answer:?}"
    );
}

/// The handler pages a stream whose shards carry the 75 character ids of a
/// release before v0.1.14: the id of a shard is a page start, and another id
/// of that length gets the clause.
#[tokio::test]
async fn describe_stream_pages_a_stream_with_long_shard_ids() {
    let name = "t".repeat(50);
    let (ctx, arn, engine) = context_with_stream_named(&name).await;
    let ids = |out: &serde_json::Value| -> Vec<String> {
        out["StreamDescription"]["Shards"]
            .as_array()
            .expect("shards")
            .iter()
            .map(|s| s["ShardId"].as_str().expect("id").to_owned())
            .collect()
    };
    let all = handle_describe_stream(json!({"StreamArn": arn}), &ctx)
        .await
        .expect("the stream describes");
    let originals = ids(&all);
    assert!(originals.len() > 1, "{originals:?}");
    let mut legacy = Vec::new();
    for (i, old) in originals.iter().enumerate() {
        let new = format!("shardId-{name}-{i:016}");
        assert_eq!(new.chars().count(), 75);
        engine
            .rename_shard_for_tests(old, &new)
            .await
            .expect("the shard is renamed");
        legacy.push(new);
    }
    let mut seen = Vec::new();
    let mut start: Option<String> = None;
    for _ in 0..=legacy.len() {
        let mut body = json!({"StreamArn": arn, "Limit": 1});
        if let Some(start) = &start {
            body["ExclusiveStartShardId"] = json!(start);
        }
        let page = handle_describe_stream(body, &ctx)
            .await
            .expect("a shard id of the stream is a page start");
        seen.extend(ids(&page));
        match page["StreamDescription"]["LastEvaluatedShardId"].as_str() {
            Some(last) => start = Some(last.to_owned()),
            None => break,
        }
    }
    assert_eq!(seen, legacy);
    let unknown = format!("shardId-{name}-{:016}", 99);
    let body = json!({"StreamArn": arn, "ExclusiveStartShardId": unknown});
    match handle_describe_stream(body, &ctx).await {
        Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, LONG_START),
        other => panic!("{other:?}"),
    }
}

/// The handler answers a storage fault on the lookup of a long start id as
/// the fault, not as the length clause.
#[tokio::test]
async fn describe_stream_answers_a_failed_long_start_lookup_as_the_fault() {
    let name = "t".repeat(50);
    let (ctx, arn, engine) = context_with_stream_named(&name).await;
    engine
        .break_shards_for_tests()
        .await
        .expect("the shard table is renamed");
    let start = format!("shardId-{name}-{:016}", 0);
    let body = json!({"StreamArn": arn, "ExclusiveStartShardId": start});
    let answer = handle_describe_stream(body, &ctx).await;
    assert!(
        matches!(answer, Err(DynamoDbError::InternalServerError(_))),
        "{answer:?}"
    );
}
