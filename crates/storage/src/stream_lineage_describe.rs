// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `DescribeStream` answer and the shard check of `GetShardIterator`;
//! see the parent module.

use extenddb_core::types::{
    KeySchemaElement, SequenceNumberRange, Shard, StreamDescription, StreamStatus,
};

use super::{ShardRow, TableStreamRow, stream_status, table_streams};
use crate::error::StorageError;
use crate::util::{shard_does_not_exist, stream_does_not_exist, stream_not_found};

/// Build a `DescribeStream` answer from the table row and all its shard rows.
/// An `ENABLING` stream lists no shards, as the service answers while the
/// table is `CREATING` (measured in us-east-1 on 2026-12-28, also with a
/// `Limit` and an `ExclusiveStartShardId`).
///
/// # Errors
///
/// `TableNotFound` with the stream-not-found message when the table has no
/// stream with this label.
#[allow(clippy::too_many_arguments)]
pub fn describe_stream(
    stream_arn: String,
    table: &TableStreamRow,
    key_schema: Vec<KeySchemaElement>,
    label: String,
    shards: &[ShardRow],
    limit: Option<i64>,
    exclusive_start_shard_id: Option<&str>,
) -> Result<StreamDescription, StorageError> {
    let stream = table_streams(table, shards)
        .into_iter()
        .find(|s| s.label == label)
        .ok_or_else(|| stream_not_found(&stream_arn))?;
    let status = stream_status(table, &label);
    let limit = extenddb_core::limits::page_size(limit.unwrap_or(100));
    let listed: &[ShardRow] = if matches!(status, StreamStatus::Enabling) {
        &[]
    } else {
        &stream.shards
    };
    let mut remaining: Vec<&ShardRow> = listed
        .iter()
        .filter(|r| exclusive_start_shard_id.is_none_or(|s| r.shard_id.as_str() > s))
        .collect();
    let last_evaluated_shard_id =
        (remaining.len() > limit).then(|| remaining[limit - 1].shard_id.clone());
    remaining.truncate(limit);
    Ok(StreamDescription {
        creation_request_date_time: None,
        stream_status: status,
        stream_view_type: stream.view_type,
        stream_arn,
        stream_label: label,
        table_name: table.table_name.clone(),
        key_schema,
        shards: remaining
            .into_iter()
            .map(|r| Shard {
                shard_id: r.shard_id.clone(),
                parent_shard_id: r.parent_shard_id.clone(),
                sequence_number_range: SequenceNumberRange {
                    starting_sequence_number: r.starting_sequence_number.clone(),
                    ending_sequence_number: r.ending_sequence_number.clone(),
                },
            })
            .collect(),
        last_evaluated_shard_id,
    })
}

/// Check that `shard_id` is a shard of the stream `label` of `table`, and
/// return its `EndingSequenceNumber` (`None` while the shard is open).
///
/// # Errors
///
/// [`crate::util::STREAM_DOES_NOT_EXIST`] when the table has no such stream,
/// and [`crate::util::SHARD_DOES_NOT_EXIST`] when the stream exists but the
/// shard is not one of its own (measured 2026-10-24 for a shard of the table's
/// other stream and for a well-formed shard id the account never had).
/// An `ENABLING` stream gets [`crate::util::STREAM_DOES_NOT_EXIST`] for any
/// shard id (measured in us-east-1 on 2026-12-28 and 2026-12-31, for the
/// whole of `CREATING`; on 2026-12-29 the answer moved to
/// [`crate::util::SHARD_DOES_NOT_EXIST`] 1 to 3 seconds after `CreateTable`).
pub fn validate_shard(
    table: Option<&TableStreamRow>,
    label: &str,
    shards: &[ShardRow],
    shard_id: &str,
) -> Result<Option<String>, StorageError> {
    let stream = table
        .and_then(|t| {
            table_streams(t, shards)
                .into_iter()
                .find(|s| s.label == label)
        })
        .ok_or_else(stream_does_not_exist)?;
    if table.is_some_and(|t| matches!(stream_status(t, label), StreamStatus::Enabling)) {
        return Err(stream_does_not_exist());
    }
    stream
        .shards
        .into_iter()
        .find(|r| r.shard_id == shard_id)
        .map(|r| r.ending_sequence_number)
        .ok_or_else(shard_does_not_exist)
}
