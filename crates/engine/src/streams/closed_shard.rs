// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The end of a closed shard, as `GetRecords` reads it.

use extenddb_storage::StreamEngine;

/// The smallest `Limit` at which a page that reaches the end of a closed shard
/// leaves `NextShardIterator` out. At a smaller `Limit` the service may keep
/// it on empty and short pages, by no rule of `Limit` alone (measured
/// 2026-12-24 to 2026-12-26: `Limit` 100, 200, 999, 1000 and absent agree on
/// every shape; 50 and 60 do not).
const MIN_LIMIT: i64 = 100;

/// Whether a page that read to the end of its batches ends the shard: the
/// backend's closed shards stop growing, `limit` is at least `MIN_LIMIT`, and
/// the shard is closed with no record after `after`.
pub(super) async fn ends_shard(
    storage: &dyn StreamEngine,
    account_id: &str,
    stream_arn: &str,
    shard_id: &str,
    after: Option<&str>,
    limit: i64,
) -> bool {
    limit >= MIN_LIMIT
        && storage.closed_shard_stops_growing()
        && has_no_more(storage, account_id, stream_arn, shard_id, after).await
}

/// Whether the shard is closed and holds no record after `after`.
///
/// A closed shard whose read came up short is read once more: a record
/// written between that read and the check keeps the next iterator. A shard
/// the store does not resolve counts as open, and a failed second read keeps
/// the iterator too: the next `GetRecords` reads again and answers the error.
pub(super) async fn has_no_more(
    storage: &dyn StreamEngine,
    account_id: &str,
    stream_arn: &str,
    shard_id: &str,
    after: Option<&str>,
) -> bool {
    if !matches!(
        storage
            .validate_shard(account_id, stream_arn, shard_id)
            .await,
        Ok(Some(_))
    ) {
        return false;
    }
    matches!(
        storage
            .get_stream_records(account_id, stream_arn, shard_id, after, 1)
            .await,
        Ok((more, _)) if more.is_empty()
    )
}
