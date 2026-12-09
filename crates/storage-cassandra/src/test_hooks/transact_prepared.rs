// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hooks of `TransactWriteItems` on tables of one account:
//!
//! * a pause after PREPARE placed the marker of every member and before the
//!   transaction commits, so a test can read the keys the transaction holds,
//!   or send another transaction over them, while the markers are set;
//! * a pause after the first member committed, so a test can read the other
//!   members while the ledger entry is `COMMITTING`;
//! * an error in place of the commit of one member, which stops the commit
//!   there, as a failed write or a process exit does;
//! * a pause in a read of a row under a marker, between the row read and the
//!   read of the transaction's ledger entry, so a test can let the
//!   transaction finish in that gap.

#[cfg(feature = "test-hooks")]
mod armed {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    use super::super::Pause;

    static PAUSES: LazyLock<Mutex<HashMap<String, Arc<Pause>>>> = LazyLock::new(Mutex::default);

    pub(super) fn take(account_id: &str) -> Option<Arc<Pause>> {
        PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(account_id)
    }

    pub(super) fn arm(account_id: &str, pause: Arc<Pause>) {
        PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(account_id.to_owned(), pause);
    }

    static COMMIT_PAUSES: LazyLock<Mutex<HashMap<String, Arc<Pause>>>> =
        LazyLock::new(Mutex::default);
    static COMMIT_FAILURES: LazyLock<Mutex<HashMap<String, usize>>> = LazyLock::new(Mutex::default);

    pub(super) fn arm_commit_pause(account_id: &str, pause: Arc<Pause>) {
        COMMIT_PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(account_id.to_owned(), pause);
    }

    pub(super) fn take_commit_pause(account_id: &str) -> Option<Arc<Pause>> {
        COMMIT_PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(account_id)
    }

    static LEDGER_READ_PAUSES: LazyLock<Mutex<HashMap<String, Arc<Pause>>>> =
        LazyLock::new(Mutex::default);

    pub(super) fn arm_ledger_read_pause(account_id: &str, pause: Arc<Pause>) {
        LEDGER_READ_PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(account_id.to_owned(), pause);
    }

    pub(super) fn take_ledger_read_pause(account_id: &str) -> Option<Arc<Pause>> {
        LEDGER_READ_PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(account_id)
    }

    pub(super) fn arm_commit_failure(account_id: &str, member: usize) {
        COMMIT_FAILURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(account_id.to_owned(), member);
    }

    pub(super) fn take_commit_failure(account_id: &str, member: usize) -> bool {
        let mut failures = COMMIT_FAILURES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if failures.get(account_id) == Some(&member) {
            failures.remove(account_id);
            return true;
        }
        false
    }
}

/// Arm a pause in the next `TransactWriteItems` on tables of `account_id`
/// whose PREPARE places every marker, between the last marker and the commit.
/// Taken once.
#[cfg(feature = "test-hooks")]
pub fn pause_after_prepare(account_id: &str) -> std::sync::Arc<super::Pause> {
    let pause = std::sync::Arc::new(super::Pause::new());
    armed::arm(account_id, std::sync::Arc::clone(&pause));
    pause
}

/// Hold here if a test armed [`pause_after_prepare`] for `account_id`.
pub(crate) async fn after_prepare(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::take(account_id) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Arm a pause in the next `TransactWriteItems` on tables of `account_id`
/// that commits a member, after its first member committed. Taken once.
#[cfg(feature = "test-hooks")]
pub fn pause_after_first_commit(account_id: &str) -> std::sync::Arc<super::Pause> {
    let pause = std::sync::Arc::new(super::Pause::new());
    armed::arm_commit_pause(account_id, std::sync::Arc::clone(&pause));
    pause
}

/// Make the commit of member `member` (in request order) of the next
/// `TransactWriteItems` on tables of `account_id` that reaches it fail with an
/// error in place of its write. Taken once.
#[cfg(feature = "test-hooks")]
pub fn fail_commit_of_member(account_id: &str, member: usize) {
    armed::arm_commit_failure(account_id, member);
}

/// Before the commit of member `member`: hold if a test armed
/// [`pause_after_first_commit`] and `member` is the second, and fail if a test
/// armed [`fail_commit_of_member`] for it.
pub(crate) async fn before_commit_of_member(
    account_id: &str,
    member: usize,
) -> Result<(), extenddb_storage::error::StorageError> {
    #[cfg(feature = "test-hooks")]
    {
        if member == 1
            && let Some(pause) = armed::take_commit_pause(account_id)
        {
            pause.hold().await;
        }
        if armed::take_commit_failure(account_id, member) {
            return Err(extenddb_storage::error::StorageError::Internal(format!(
                "test hook: the commit of member {member} failed"
            )));
        }
    }
    let _ = (account_id, member);
    Ok(())
}

/// Arm a pause in the next read of a row under a marker on tables of
/// `account_id`, after the row read and before the read of the ledger entry.
/// Taken once.
#[cfg(feature = "test-hooks")]
pub fn pause_before_ledger_read(account_id: &str) -> std::sync::Arc<super::Pause> {
    let pause = std::sync::Arc::new(super::Pause::new());
    armed::arm_ledger_read_pause(account_id, std::sync::Arc::clone(&pause));
    pause
}

/// Hold here if a test armed [`pause_before_ledger_read`] for `account_id`.
pub(crate) async fn before_ledger_read(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::take_ledger_read_pause(account_id) {
        pause.hold().await;
    }
    let _ = account_id;
}
