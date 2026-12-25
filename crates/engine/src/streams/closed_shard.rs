// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The end of a closed shard, as `GetRecords` reads it.

use extenddb_storage::StreamEngine;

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
