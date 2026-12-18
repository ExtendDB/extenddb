// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hooks of the claimed write's timestamps (`data::claim_time`):
//!
//! * a lead or a lag on the clock readings of the transactions of one
//!   account only, on top of [`super::lead_update_item_timestamps`], the
//!   shape of a second application host whose clock differs from the one
//!   serving the single-item writes;
//! * a pause between a claimed put's or update's claim and the read of the
//!   claim's write time, so a test can take the claim away in the gap;
//! * a failure of that read, so a test can see the claim released;
//! * a pause before a claimed delete's claim, after its read of the row, so
//!   a test can write the key in the gap.

/// The lead in microseconds of the transactions of an account and the pause
/// before the claim's write-time read, by account.
#[cfg(feature = "test-hooks")]
mod armed {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    use super::super::Pause;

    #[derive(Default)]
    pub(super) struct Hooks {
        pub(super) transaction_lead: HashMap<String, i64>,
        pub(super) before_claim_read: HashMap<String, Arc<Pause>>,
        pub(super) failed_claim_reads: std::collections::HashSet<String>,
        pub(super) before_delete_claim: HashMap<String, Arc<Pause>>,
    }

    static HOOKS: LazyLock<Mutex<Hooks>> = LazyLock::new(Mutex::default);

    pub(super) fn with_hooks<T>(f: impl FnOnce(&mut Hooks) -> T) -> T {
        let mut hooks = HOOKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut hooks)
    }
}

/// Add `lead_micros` to the start time and the version clock of every
/// `transact_write_items_impl` call in `account_id` (minus when negative), on
/// top of [`super::lead_update_item_timestamps`], until [`clear`] or
/// [`super::clear_update_item_losses`].
#[cfg(feature = "test-hooks")]
pub fn lead_transaction_timestamps(account_id: &str, lead_micros: i64) {
    armed::with_hooks(|hooks| {
        hooks
            .transaction_lead
            .insert(account_id.to_owned(), lead_micros);
    });
}

/// Disarm the transaction lead and the pause armed for `account_id`.
#[cfg(feature = "test-hooks")]
pub fn clear(account_id: &str) {
    armed::with_hooks(|hooks| {
        hooks.transaction_lead.remove(account_id);
        hooks.before_claim_read.remove(account_id);
        hooks.failed_claim_reads.remove(account_id);
        hooks.before_delete_claim.remove(account_id);
    });
}

/// The microseconds a transaction in `account_id` adds to its clock
/// readings: the single-item writes' lead plus the transactions' own.
pub(crate) fn transaction_lead_micros(account_id: &str) -> i64 {
    #[cfg(feature = "test-hooks")]
    {
        super::update_item_timestamp_lead_micros(account_id)
            + armed::with_hooks(|hooks| {
                hooks.transaction_lead.get(account_id).copied().unwrap_or(0)
            })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        0
    }
}

/// Pause the next claimed put or update on tables of `account_id` after its
/// claim applied and before it reads the claim's write time. Taken once, then
/// disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_claim_read(account_id: &str) -> std::sync::Arc<super::Pause> {
    let pause = std::sync::Arc::new(super::Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_claim_read
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause before the claim's write-time read on
/// tables of `account_id`.
pub(crate) async fn before_claim_read(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_claim_read.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Make the next read of a claim's write time on tables of `account_id` fail,
/// as a read that times out does. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn fail_next_claim_read(account_id: &str) {
    armed::with_hooks(|hooks| {
        hooks.failed_claim_reads.insert(account_id.to_owned());
    });
}

/// Whether a test armed a failure of this claim write-time read on tables of
/// `account_id`; takes it.
pub(crate) fn claim_read_fails(account_id: &str) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| hooks.failed_claim_reads.remove(account_id))
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        false
    }
}

/// Pause the next claimed DeleteItem on tables of `account_id` after it read
/// the row and before it takes the claim. Taken once, then disarmed.
#[cfg(feature = "test-hooks")]
pub fn pause_before_delete_claim(account_id: &str) -> std::sync::Arc<super::Pause> {
    let pause = std::sync::Arc::new(super::Pause::new());
    armed::with_hooks(|hooks| {
        hooks
            .before_delete_claim
            .insert(account_id.to_owned(), std::sync::Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed a pause before a claimed delete's claim on
/// tables of `account_id`.
pub(crate) async fn before_delete_claim(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = armed::with_hooks(|hooks| hooks.before_delete_claim.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}
