// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hooks of the `ClientRequestToken` path of `TransactWriteItems`, keyed by
//! the account a test owns:
//!
//! * pauses at six points ([`TokenPoint`]), so a test can send the same
//!   token while the first send holds it, move a send on while a recovery
//!   pass holds, or drop a send or a recovery pass there, as a client
//!   disconnect or a crash does;
//! * a count of token marks that fail before they reach Cassandra, to
//!   exercise a commit whose token mark fails;
//! * the TTL of a row in flight, in place of `IN_FLIGHT_TTL_SECS`.

/// Where a token pause holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TokenPoint {
    /// Inside the reservation, right after the token row is written: the
    /// send's ledger entry exists here, and PREPARE has not started.
    AfterTokenReserved,
    /// After a send committed or rolled back its items, before it marks the
    /// token row committed or deletes it.
    BeforeTokenResolved,
    /// In a reservation that found a row in flight without a ledger entry,
    /// between that ledger read and the delete of the row.
    BeforeStaleRowDelete,
    /// In the recovery of a ledger entry, after its items are resolved and
    /// its token row, if it has one, and before the entry is deleted.
    BeforeRecoveryLedgerDelete,
    /// In the recovery of a ledger entry, after the first read found it
    /// PREPARING and before the worker moves it to CANCELLING.
    BeforeLedgerClaim,
    /// In recovery's read of a table by its id, after the catalog row of the
    /// id gave the table's name and before the key info is read by name.
    BeforeTableKeyInfo,
}

#[cfg(feature = "test-hooks")]
mod armed {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    use super::super::Pause;
    use super::TokenPoint;

    #[derive(Default)]
    pub(super) struct Hooks {
        pub(super) pauses: HashMap<(TokenPoint, String), Arc<Pause>>,
        pub(super) mark_failures: HashMap<String, usize>,
        pub(super) in_flight_ttl: HashMap<String, i32>,
    }

    static HOOKS: LazyLock<Mutex<Hooks>> = LazyLock::new(Mutex::default);

    pub(super) fn with_hooks<T>(f: impl FnOnce(&mut Hooks) -> T) -> T {
        let mut hooks = HOOKS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(&mut hooks)
    }
}

/// Arm a pause at `point` in the next send (or recovery pass) of
/// `account_id` that reaches it. Taken once.
#[cfg(feature = "test-hooks")]
pub fn pause_at(point: TokenPoint, account_id: &str) -> std::sync::Arc<super::Pause> {
    let pause = std::sync::Arc::new(super::Pause::new());
    armed::with_hooks(|hooks| {
        hooks.pauses.insert(
            (point, account_id.to_owned()),
            std::sync::Arc::clone(&pause),
        );
    });
    pause
}

/// [`pause_at`] [`TokenPoint::AfterTokenReserved`].
#[cfg(feature = "test-hooks")]
pub fn pause_after_token_reserved(account_id: &str) -> std::sync::Arc<super::Pause> {
    pause_at(TokenPoint::AfterTokenReserved, account_id)
}

/// [`pause_at`] [`TokenPoint::BeforeTokenResolved`].
#[cfg(feature = "test-hooks")]
pub fn pause_before_token_resolved(account_id: &str) -> std::sync::Arc<super::Pause> {
    pause_at(TokenPoint::BeforeTokenResolved, account_id)
}

/// Make the next `count` token marks of `account_id` fail.
#[cfg(feature = "test-hooks")]
pub fn fail_token_marks(account_id: &str, count: usize) {
    armed::with_hooks(|hooks| {
        hooks.mark_failures.insert(account_id.to_owned(), count);
    });
}

/// Write the rows in flight of `account_id` with a TTL of `secs`.
#[cfg(feature = "test-hooks")]
pub fn set_in_flight_ttl(account_id: &str, secs: i32) {
    armed::with_hooks(|hooks| {
        hooks.in_flight_ttl.insert(account_id.to_owned(), secs);
    });
}

async fn hold(point: TokenPoint, account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) =
        armed::with_hooks(|hooks| hooks.pauses.remove(&(point, account_id.to_owned())))
    {
        pause.hold().await;
    }
    let _ = (point, account_id);
}

/// Hold here if a test armed a pause after the token reservation.
pub(crate) async fn after_token_reserved(account_id: &str) {
    hold(TokenPoint::AfterTokenReserved, account_id).await;
}

/// Hold here if a test armed a pause before the token row is resolved.
pub(crate) async fn before_token_resolved(account_id: &str) {
    hold(TokenPoint::BeforeTokenResolved, account_id).await;
}

/// Hold here if a test armed a pause before a stale row is deleted.
pub(crate) async fn before_stale_row_delete(account_id: &str) {
    hold(TokenPoint::BeforeStaleRowDelete, account_id).await;
}

/// Hold here if a test armed a pause before recovery deletes an entry.
pub(crate) async fn before_recovery_ledger_delete(account_id: &str) {
    hold(TokenPoint::BeforeRecoveryLedgerDelete, account_id).await;
}

/// Hold here if a test armed a pause before recovery claims an entry it
/// read as PREPARING.
pub(crate) async fn before_ledger_claim(account_id: &str) {
    hold(TokenPoint::BeforeLedgerClaim, account_id).await;
}

/// Hold here if a test armed a pause between recovery's read of a table's
/// name by its id and its read of the key info by that name.
pub(crate) async fn before_table_key_info(account_id: &str) {
    hold(TokenPoint::BeforeTableKeyInfo, account_id).await;
}

/// Whether a test asked for this token mark of `account_id` to fail; takes
/// one of the armed failures.
pub(crate) fn token_mark_fails(account_id: &str) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        armed::with_hooks(|hooks| match hooks.mark_failures.get_mut(account_id) {
            Some(left) if *left > 0 => {
                *left -= 1;
                true
            }
            _ => false,
        })
    }
    #[cfg(not(feature = "test-hooks"))]
    {
        let _ = account_id;
        false
    }
}

/// The TTL of a row in flight of `account_id`.
pub(crate) fn in_flight_ttl(account_id: &str) -> i32 {
    #[cfg(feature = "test-hooks")]
    if let Some(secs) = armed::with_hooks(|hooks| hooks.in_flight_ttl.get(account_id).copied()) {
        return secs;
    }
    let _ = account_id;
    crate::data::IN_FLIGHT_TTL_SECS
}
