// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `ShardFilter` member of `DescribeStream`.
//!
//! Measured in us-east-1 on 2026-12-12, each request twice. A `ShardFilter`
//! that is not a JSON object (an array, a string) is `SerializationException`
//! before anything else; the service sends an array no message. Then an empty
//! or malformed `StreamArn` is `Invalid StreamArn` (the handler checks it
//! before the member constraints). Then the member constraints join one message
//! in the order `exclusiveStartShardId`, `shardFilter.shardId` (28 to 65
//! characters), `shardFilter.type` (the one value `CHILD_SHARDS`, case
//! sensitive), `limit`. Then a filter without a `Type` (absent or null) is HTTP
//! 500 `InternalFailure` with no message before the stream is looked up, and a
//! filter beside an `ExclusiveStartShardId` is refused with
//! [`WITH_EXCLUSIVE_START`], also before the lookup (a stream that does not
//! exist gets that refusal). A filter without a `ShardId` is HTTP 500
//! `InternalServerError` "Internal server error" once the stream is found
//! ("Requested resource not found: Stream: <arn> not found" otherwise). A
//! filter naming a shard of the stream lists the shards whose `ParentShardId`
//! is that shard (none for a shard without children, open or closed, also with
//! `Limit` 1 or 101: the `Limit` maximum is not checked with a filter). A
//! filter naming any other id of 28 to 65 characters, a shard of another stream
//! included, is `ResourceNotFoundException` "Requested resource not found:
//! Shard does not exist". A null `ShardFilter` is no filter.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{DescribeStreamInput, Shard, StreamDescription, StreamStatus};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::SHARD_DOES_NOT_EXIST;
use serde::Deserialize;
use serde_json::Value;

use super::{SHARD_ID_MAX_LEN, SHARD_ID_MIN_LEN, clause, storage_to_dynamo};
use crate::OperationContext;

/// The one `ShardFilter` `Type` the service accepts.
const CHILD_SHARDS: &str = "CHILD_SHARDS";

/// The refusal of a request that sends both `ShardFilter` and
/// `ExclusiveStartShardId`.
pub(crate) const WITH_EXCLUSIVE_START: &str =
    "ShardFilter and ExclusiveStartShardId both should not be specified in the request.";

/// The `ShardFilter` member as sent. Both members stay optional, because the
/// service answers a filter without either of them at a point of its own.
#[derive(Debug, Default, Deserialize)]
pub(super) struct ShardFilter {
    #[serde(rename = "Type", default)]
    filter_type: Option<String>,
    #[serde(rename = "ShardId", default)]
    shard_id: Option<String>,
}

/// Read the `ShardFilter` member of a `DescribeStream` body. Absent and null
/// are both no filter. Only a JSON object is a filter: the derived reader
/// would take an array as the members in order, where the service answers
/// `SerializationException` with no message.
pub(super) fn read(body: &Value) -> Result<Option<ShardFilter>, DynamoDbError> {
    match body.get("ShardFilter") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(_)) => Err(DynamoDbError::SerializationException(String::new())),
        Some(v) => ShardFilter::deserialize(v)
            .map(Some)
            .map_err(|e| DynamoDbError::SerializationException(e.to_string())),
    }
}

/// The member-constraint clauses of `filter`, in the service's order.
pub(super) fn clauses(filter: Option<&ShardFilter>) -> Vec<String> {
    let mut clauses = Vec::new();
    let Some(filter) = filter else {
        return clauses;
    };
    let len = filter.shard_id.as_deref().map(|s| s.chars().count());
    if len.is_some_and(|n| n < SHARD_ID_MIN_LEN) {
        clauses.push(clause(
            "shardFilter.shardId",
            "have length greater than or equal to 28",
        ));
    } else if len.is_some_and(|n| n > SHARD_ID_MAX_LEN) {
        clauses.push(clause(
            "shardFilter.shardId",
            "have length less than or equal to 65",
        ));
    }
    if filter
        .filter_type
        .as_deref()
        .is_some_and(|t| t != CHILD_SHARDS)
    {
        clauses.push(clause(
            "shardFilter.type",
            "satisfy enum value set: [CHILD_SHARDS]",
        ));
    }
    clauses
}

/// The filter checks the service makes after the member constraints and
/// before it looks the stream up.
fn check_before_lookup(
    input: &DescribeStreamInput,
    filter: &ShardFilter,
) -> Result<(), DynamoDbError> {
    if filter.filter_type.is_none() {
        return Err(DynamoDbError::InternalFailure);
    }
    if input.exclusive_start_shard_id.is_some() {
        return Err(DynamoDbError::ValidationException(
            WITH_EXCLUSIVE_START.to_owned(),
        ));
    }
    Ok(())
}

/// Describe the stream of a request that carries `filter`, with only the
/// children of the filter's shard, once the member constraints have passed.
pub(super) async fn describe(
    ctx: &OperationContext,
    input: &DescribeStreamInput,
    filter: &ShardFilter,
) -> Result<StreamDescription, DynamoDbError> {
    check_before_lookup(input, filter)?;
    let account_id: &str = &ctx.account_id;
    let storage = ctx.storage.as_ref();
    let arn = input.stream_arn.as_str();
    let (mut desc, shards) = stream_shards(arn, |start| {
        read_page(storage, account_id, arn, i64::MAX, start)
    })
    .await?;
    let Some(parent) = filter.shard_id.as_deref() else {
        return Err(server_error());
    };
    // An ENABLING stream lists no shards and refuses no parent (measured in
    // us-east-1 on 2026-12-28, also with Limit 101, two tables each).
    if matches!(desc.stream_status, StreamStatus::Enabling) {
        return Ok(desc);
    }
    desc.shards = children_of(shards, parent)?;
    Ok(desc)
}

/// The stream's description and every one of its shards. The handler asks
/// for one page of `i64::MAX` shards, which every backend answers whole (its
/// page size is the `Limit`, clamped to `usize`). A backend that cuts the
/// page shorter is read on from its `LastEvaluatedShardId`, and the reading
/// stops at a cursor that does not move forward.
async fn stream_shards<F, Fut>(
    stream_arn: &str,
    mut read_page: F,
) -> Result<(StreamDescription, Vec<Shard>), DynamoDbError>
where
    F: FnMut(Option<String>) -> Fut,
    Fut: Future<Output = Result<StreamDescription, StorageError>>,
{
    let mut desc = read_page(None).await.map_err(storage_to_dynamo)?;
    let mut shards = std::mem::take(&mut desc.shards);
    let mut previous: Option<String> = None;
    while let Some(start) = desc.last_evaluated_shard_id.take() {
        if previous.as_deref().is_some_and(|p| start.as_str() <= p) {
            tracing::error!(%stream_arn, %start, "describe_stream cursor did not advance");
            return Err(server_error());
        }
        previous = Some(start.clone());
        let next = read_page(Some(start)).await.map_err(storage_to_dynamo)?;
        shards.extend(next.shards);
        desc.last_evaluated_shard_id = next.last_evaluated_shard_id;
    }
    Ok((desc, shards))
}

/// One page of `page_limit` shards of `stream_arn` from the backend, after
/// `start`.
async fn read_page(
    storage: &dyn extenddb_storage::StorageEngine,
    account_id: &str,
    stream_arn: &str,
    page_limit: i64,
    start: Option<String>,
) -> Result<StreamDescription, StorageError> {
    let page = DescribeStreamInput {
        stream_arn: stream_arn.to_owned(),
        limit: Some(page_limit),
        exclusive_start_shard_id: start,
    };
    storage.describe_stream(account_id, &page).await
}

/// The shards whose `ParentShardId` is `parent`, or `Shard does not exist`
/// when `parent` is not one of `shards`.
fn children_of(mut shards: Vec<Shard>, parent: &str) -> Result<Vec<Shard>, DynamoDbError> {
    if !shards.iter().any(|s| s.shard_id == parent) {
        return Err(DynamoDbError::ResourceNotFoundException(
            SHARD_DOES_NOT_EXIST.to_owned(),
        ));
    }
    shards.retain(|s| s.parent_shard_id.as_deref() == Some(parent));
    Ok(shards)
}

/// The service's answer to a filter without a `ShardId`: HTTP 500,
/// `InternalServerError` "Internal server error". A filter without `Type`
/// gets [`DynamoDbError::InternalFailure`] instead.
fn server_error() -> DynamoDbError {
    DynamoDbError::InternalServerError("Internal server error".to_owned())
}

#[cfg(all(test, feature = "partiql"))]
#[path = "describe_filter_tests.rs"]
mod tests;
