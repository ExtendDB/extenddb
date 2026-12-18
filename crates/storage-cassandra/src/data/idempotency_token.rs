// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `ClientRequestToken` rows of `TransactWriteItems`, in the catalog
//! keyspace's `transaction_tokens` (migration 16), one partition per account
//! and token.
//!
//! A row records the send that holds its token:
//!
//! * `state = 'IN_FLIGHT'`, `txn_id`: the send whose ledger entry is
//!   `txn_id` holds the token and has neither committed nor cancelled. The
//!   reservation writes the row with a TTL ([`IN_FLIGHT_TTL_SECS`]), so a
//!   token whose send stopped in PREPARE and whose entry recovery cannot
//!   resolve does not stay held. Before the send moves its entry to
//!   COMMITTING it rewrites the row without the TTL
//!   ([`CassandraEngine::pin_token_row`]), so the token of a transaction that
//!   may commit never expires; a send whose rewrite does not apply (the row
//!   expired, or recovery released it) does not commit.
//! * `state = 'COMMITTED'`: the transaction committed. Written without a TTL.
//!
//! `created_at` is the time the send reserved the token. The pin writes that
//! time again, and the commit mark, by the send or by the recovery worker,
//! leaves it as the pin wrote it. A replay answers it, and the engine leaves
//! out of a replay a table created after it.
//!
//! A row of `idempotency_tokens_by_account`, where 1.2.0 and earlier kept
//! their tokens, is read as a committed token. Migration 16 is breaking, so
//! no 1.2.0 server writes that table beside this version.
//!
//! A send writes its ledger entry, then reserves the token, marks the row
//! committed (or deletes it, on a cancel) before it deletes that entry, and
//! the recovery worker does the same for an entry it resolves. A row in
//! flight whose ledger entry is gone was therefore left by a send that ended
//! without resolving it, and a later send deletes it and runs.
//!
//! A same-token send that finds the token in flight answers
//! `TransactionInProgress` at once, as the service does (measured: the
//! service answers it before the holder's own answer arrives), and
//! `IdempotentMismatch` when its fingerprint differs. A send after the
//! holder committed answers as a replay; a send after it cancelled runs as a
//! new request.

use cdrs_tokio::types::IntoRustByName as _;
use cdrs_tokio::types::rows::Row;
use extenddb_storage::error::StorageError;
use uuid::Uuid;

use crate::CassandraEngine;
use crate::cassandra_util::{apply_lwt, get_column, query_lwt, query_optional};

/// The TTL of a row in flight whose send has not reached COMMITTING: an
/// hour, longer than any PREPARE and the recovery worker's pass over it (an
/// entry older than 60 s, scanned every 30 s). A row that outlives it was
/// left by a send whose ledger entry the worker could not resolve; the token
/// is then free, and the send, if it resumes, cannot pin the row.
pub(crate) const IN_FLIGHT_TTL_SECS: i32 = 3600;

const IN_FLIGHT: &str = "IN_FLIGHT";
const COMMITTED: &str = "COMMITTED";

/// The most passes one send makes over the token row before it answers
/// `TransactionInProgress`. A pass ends without an answer only when the
/// send deleted a row its holder left, or when the row it lost to was gone
/// before the next pass; this bounds a run of such passes.
const MAX_PASSES: usize = 8;

/// What a token row records.
#[derive(Debug, PartialEq)]
enum TokenRow {
    /// The transaction committed; holds its fingerprint and the row's
    /// `created_at` ([`token_created_at`]).
    Committed {
        fingerprint: String,
        created_at: Option<f64>,
    },
    /// The send of ledger entry `txn_id` holds the token; `created_at` is
    /// the row's, epoch milliseconds.
    InFlight {
        txn_id: Uuid,
        fingerprint: String,
        created_at: Option<i64>,
    },
}

impl TokenRow {
    /// The row of the columns of `row`, as a `SELECT` or a lightweight
    /// transaction that did not apply returns them.
    fn from_row(row: &Row, context: &str) -> Result<Self, StorageError> {
        let state: String = get_column(row, "state", context)?;
        let fingerprint: String = get_column(row, "fingerprint", context)?;
        if state == IN_FLIGHT {
            let txn_id: Uuid = get_column(row, "txn_id", context)?;
            Ok(Self::InFlight {
                txn_id,
                fingerprint,
                created_at: row.get_by_name("created_at").ok().flatten(),
            })
        } else {
            Ok(Self::Committed {
                fingerprint,
                created_at: token_created_at(row),
            })
        }
    }
}

/// The `created_at` of a token row, read as `TableKeyInfo::creation_date_time`
/// is read (`ddl.rs`): epoch milliseconds, as seconds. `None` when the column
/// is null.
fn token_created_at(row: &Row) -> Option<f64> {
    let millis: Option<i64> = row.get_by_name("created_at").ok().flatten();
    millis.map(crate::cassandra_util::millis_to_seconds_f64)
}

/// The answer for a committed token whose row has fingerprint `stored` and
/// `created_at`.
fn committed_answer(stored: &str, created_at: Option<f64>, fingerprint: &str) -> StorageError {
    if stored == fingerprint {
        StorageError::IdempotentReplay { created_at }
    } else {
        StorageError::IdempotentMismatch
    }
}

impl CassandraEngine {
    /// The answer for a token 1.2.0 or earlier stored, whose rows are
    /// committed tokens; `Ok(())` when it stored none.
    pub(super) async fn check_legacy_token(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
    ) -> Result<(), StorageError> {
        let keyspace = self.catalog_keyspace();
        let row = query_optional::<StorageError>(
            &self.session,
            &format!(
                "SELECT fingerprint, created_at FROM {keyspace}.idempotency_tokens_by_account \
                 WHERE account_id = ? AND \"token\" = ?"
            ),
            cdrs_tokio::query_values!(account_id, token),
            "check_legacy_token",
        )
        .await?;
        match row {
            Some(row) => {
                let stored: String = get_column(&row, "fingerprint", "check_legacy_token")?;
                Err(committed_answer(
                    &stored,
                    token_created_at(&row),
                    fingerprint,
                ))
            }
            None => Ok(()),
        }
    }

    /// Reserve the token for the send of ledger entry `txn_id`, which the
    /// caller has written. A lightweight transaction that does not apply
    /// returns the row that holds the token, which answers the send:
    /// `IdempotentReplay` or `IdempotentMismatch` for a committed row,
    /// `IdempotentMismatch` for a row in flight with another fingerprint,
    /// `TransactionInProgress` for a row in flight whose holder's ledger
    /// entry exists. A row in flight whose ledger entry is gone is deleted,
    /// and the send tries again. Returns the row's `created_at`, epoch
    /// milliseconds, which the send's pin writes again
    /// ([`Self::pin_token_row`]).
    pub(super) async fn reserve_idempotency_token(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
        txn_id: Uuid,
    ) -> Result<i64, StorageError> {
        let keyspace = self.catalog_keyspace();
        let ttl = crate::test_hooks::transact_token::in_flight_ttl(account_id);
        let insert = format!(
            "INSERT INTO {keyspace}.transaction_tokens \
             (account_id, \"token\", state, txn_id, fingerprint, created_at) \
             VALUES (?, ?, ?, ?, ?, ?) IF NOT EXISTS USING TTL {ttl}"
        );
        for _ in 0..MAX_PASSES {
            let now = crate::cassandra_util::now_millis();
            let result = query_lwt(
                &self.session,
                &insert,
                cdrs_tokio::query_values!(account_id, token, IN_FLIGHT, txn_id, fingerprint, now),
            )
            .await?;
            let Some(row) = lwt_row(&result)? else {
                continue;
            };
            let applied: bool = row.get_r_by_name("[applied]").map_err(|e| {
                StorageError::Internal(format!("reserve_idempotency_token [applied]: {e}"))
            })?;
            if applied {
                crate::test_hooks::transact_token::after_token_reserved(account_id).await;
                return Ok(now);
            }
            match TokenRow::from_row(&row, "reserve_idempotency_token")? {
                TokenRow::Committed {
                    fingerprint: stored,
                    created_at,
                } => return Err(committed_answer(&stored, created_at, fingerprint)),
                TokenRow::InFlight {
                    fingerprint: held, ..
                } if held != fingerprint => return Err(StorageError::IdempotentMismatch),
                // The send's own reservation, whose answer was lost: the row
                // holds the time that reservation wrote.
                TokenRow::InFlight {
                    txn_id: held,
                    created_at,
                    ..
                } if held == txn_id => return Ok(created_at.unwrap_or(now)),
                TokenRow::InFlight { txn_id: held, .. } => {
                    if self
                        .ledger_entry_exists(&self.account_keyspace(account_id), held)
                        .await?
                    {
                        return Err(StorageError::TransactionInProgress);
                    }
                    // The holder ended without resolving the row. The
                    // condition keeps a row another send reserved since.
                    crate::test_hooks::transact_token::before_stale_row_delete(account_id).await;
                    self.release_token_row(account_id, token, held).await?;
                }
            }
        }
        Err(StorageError::TransactionInProgress)
    }

    /// Pin the token row the send of ledger entry `txn_id` holds in flight,
    /// before the send moves its entry to COMMITTING: rewrite the row without
    /// the reservation's TTL, with `created_at` the time of the reservation
    /// (`reserved_at`, epoch milliseconds). Returns whether the row was still
    /// that send's: when it is not (it expired, or recovery released it), the
    /// row is left as it is, and the send must not commit.
    pub(crate) async fn pin_token_row(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
        txn_id: Uuid,
        reserved_at: i64,
    ) -> Result<bool, StorageError> {
        let keyspace = self.catalog_keyspace();
        // An UPDATE writes its columns without a TTL; every regular column is
        // written, so none keeps the reservation's. The row's primary key
        // liveness keeps the reservation's TTL, and a row with a live column
        // outlives it.
        apply_lwt::<StorageError>(
            &self.session,
            &format!(
                "UPDATE {keyspace}.transaction_tokens \
                 SET state = ?, txn_id = ?, fingerprint = ?, created_at = ? \
                 WHERE account_id = ? AND \"token\" = ? IF state = ? AND txn_id = ?"
            ),
            cdrs_tokio::query_values!(
                IN_FLIGHT,
                txn_id,
                fingerprint,
                reserved_at,
                account_id,
                token,
                IN_FLIGHT,
                txn_id
            ),
            "pin_token_row",
        )
        .await
    }

    /// Mark the token row the send of ledger entry `txn_id` holds in flight
    /// committed. Only `state` is written: the pin wrote the other columns
    /// without a TTL, and `created_at` stays the reservation's. Returns
    /// whether the row was still that send's; a row that is not is left as
    /// it is.
    async fn mark_token_committed(
        &self,
        account_id: &str,
        token: &str,
        txn_id: Uuid,
    ) -> Result<bool, StorageError> {
        if crate::test_hooks::transact_token::token_mark_fails(account_id) {
            return Err(StorageError::Internal(
                "mark_token_committed: failed by a test hook".to_owned(),
            ));
        }
        let keyspace = self.catalog_keyspace();
        apply_lwt::<StorageError>(
            &self.session,
            &format!(
                "UPDATE {keyspace}.transaction_tokens SET state = ? \
                 WHERE account_id = ? AND \"token\" = ? IF state = ? AND txn_id = ?"
            ),
            cdrs_tokio::query_values!(COMMITTED, account_id, token, IN_FLIGHT, txn_id),
            "mark_token_committed",
        )
        .await
    }

    /// Delete the token row while the send of ledger entry `txn_id` holds
    /// it in flight. A row another send reserved, or a committed row, is
    /// left as it is.
    pub(crate) async fn release_token_row(
        &self,
        account_id: &str,
        token: &str,
        txn_id: Uuid,
    ) -> Result<bool, StorageError> {
        let keyspace = self.catalog_keyspace();
        apply_lwt::<StorageError>(
            &self.session,
            &format!(
                "DELETE FROM {keyspace}.transaction_tokens \
                 WHERE account_id = ? AND \"token\" = ? IF state = ? AND txn_id = ?"
            ),
            cdrs_tokio::query_values!(account_id, token, IN_FLIGHT, txn_id),
            "release_token_row",
        )
        .await
    }

    /// Resolve the token the send of ledger entry `txn_id` held: mark it
    /// committed, or release it when the transaction cancelled. A row that
    /// no longer holds that reservation is left as it is.
    pub(crate) async fn resolve_idempotency_token(
        &self,
        account_id: &str,
        token: &str,
        txn_id: Uuid,
        committed: bool,
    ) -> Result<(), StorageError> {
        let held = if committed {
            self.mark_token_committed(account_id, token, txn_id).await?
        } else {
            self.release_token_row(account_id, token, txn_id).await?
        };
        if !held {
            tracing::debug!("token of txn {txn_id} no longer held by it; row left unchanged");
        }
        Ok(())
    }

    /// The account of an account keyspace of this deployment.
    pub(super) fn account_of_keyspace<'a>(&self, keyspace: &'a str) -> Option<&'a str> {
        keyspace.strip_prefix(&format!("{}_account_", self.keyspace_prefix))
    }
}

/// The one row of a lightweight transaction's answer.
fn lwt_row(result: &cdrs_tokio::frame::Envelope) -> Result<Option<Row>, StorageError> {
    let body = result
        .response_body()
        .map_err(|e| StorageError::Internal(format!("lightweight transaction answer: {e}")))?;
    Ok(body.into_rows().and_then(|rows| rows.into_iter().next()))
}
