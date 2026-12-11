// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The deletion of a prefix that the prefix duties and the tombstone duty
//! share (the reconciler's module doc).

use extenddb_storage::backup_catalog::BackupRow;

use super::{Acted, DUTY_DELETION_BOUND, StoreCalls};

/// The store's deletion of `prefix`, the prefix of `row` (a `status` row),
/// ending by `deadline`; `clause` follows the backup in each log line and
/// says what the deletion is for, empty when nothing is added. The store
/// checks the deadline before each removal, so a call that resumes past it
/// (a paused process) starts no other; the timeout ends a step that does
/// not answer. The deletion also removes what the store's listing hides
/// (the filesystem store's temporaries, directories and names failing the
/// key rule; S3 keys failing the key rule and in-progress multipart
/// uploads). [`Acted::Done`] once the deletion finished; a store failure is
/// logged and left for the next cycle ([`Acted::Skipped`]); a deletion that
/// stops at or reaches `deadline` stops the duty ([`Acted::OutOfTime`]).
pub(super) async fn delete_prefix_within(
    store: StoreCalls<'_>,
    row: &BackupRow,
    status: &str,
    prefix: &str,
    deadline: tokio::time::Instant,
    clause: &str,
) -> Acted {
    match tokio::time::timeout_at(deadline, store.delete_prefix_before(prefix, deadline)).await {
        Ok(Ok(done)) if done.finished => {
            if done.deleted > 0 {
                tracing::info!(
                    "deleted {} object(s) under the prefix of {status} backup {} (account \
                     {}){clause}",
                    done.deleted,
                    row.backup_arn,
                    row.account_id
                );
            }
            Acted::Done
        }
        Ok(Ok(done)) => {
            tracing::warn!(
                "the deletion of the prefix of {status} backup {} (account {}){clause} reached \
                 its {} s bound after {} object(s) and stopped; the duty stops for this cycle \
                 and the next cycle continues",
                row.backup_arn,
                row.account_id,
                DUTY_DELETION_BOUND.as_secs(),
                done.deleted
            );
            Acted::OutOfTime
        }
        Ok(Err(e)) => {
            tracing::error!(
                "could not delete the prefix of {status} backup {} (account {}){clause}; the \
                 next cycle retries: {e}",
                row.backup_arn,
                row.account_id
            );
            Acted::Skipped
        }
        Err(_) => {
            tracing::warn!(
                "the deletion of the prefix of {status} backup {} (account {}){clause} did not \
                 end within {} s and was stopped; the duty stops for this cycle and the next \
                 cycle continues",
                row.backup_arn,
                row.account_id,
                DUTY_DELETION_BOUND.as_secs()
            );
            Acted::OutOfTime
        }
    }
}
