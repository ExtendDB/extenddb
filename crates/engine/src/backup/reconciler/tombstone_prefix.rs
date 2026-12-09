// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The tombstone duty's deletion of a prefix before the row's removal
//! (the reconciler's module doc).

use extenddb_storage::backup_catalog::{BackupRow, BackupStatus};

use super::{Acted, DUTY_DELETION_BOUND, StoreCalls};

/// The tombstone duty's deletion of a prefix that lists nothing, before the
/// row's removal: the store's deletion removes what its listing hides (the
/// filesystem store's temporaries, directories and names failing the key
/// rule; S3 keys failing the key rule and in-progress multipart uploads).
/// [`Acted::Done`] once the deletion finished; a store failure is logged and
/// the row kept for the next cycle ([`Acted::Skipped`]); a deletion that
/// reaches `deadline` stops the duty ([`Acted::OutOfTime`]).
pub(super) async fn clear_hidden_entries(
    store: StoreCalls<'_>,
    row: &BackupRow,
    status: BackupStatus,
    prefix: &str,
    deadline: tokio::time::Instant,
) -> Acted {
    match tokio::time::timeout_at(deadline, store.delete_prefix_before(prefix, deadline)).await {
        Ok(Ok(done)) if done.finished => {
            if done.deleted > 0 {
                tracing::info!(
                    "deleted {} entr(ies) its listing does not show under the prefix of {status} \
                     backup {} (account {}) before removing its row",
                    done.deleted,
                    row.backup_arn,
                    row.account_id
                );
            }
            Acted::Done
        }
        Ok(Err(e)) => {
            tracing::error!(
                "could not delete the prefix of {status} backup {} (account {}) before removing \
                 its row; the row is kept and the next cycle retries: {e}",
                row.backup_arn,
                row.account_id
            );
            Acted::Skipped
        }
        Ok(Ok(_)) | Err(_) => {
            tracing::warn!(
                "the deletion of the prefix of {status} backup {} (account {}) before its row's \
                 removal did not end within {} s; the row is kept, the duty stops for this cycle \
                 and the next cycle continues",
                row.backup_arn,
                row.account_id,
                DUTY_DELETION_BOUND.as_secs()
            );
            Acted::OutOfTime
        }
    }
}
