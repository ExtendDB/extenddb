// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `ClientRequestToken` check of a TransactWriteItems, inside the
//! transaction that writes its items.

use extenddb_storage::error::StorageError;

use super::index::db_error;

/// Check an idempotency token within an existing transaction.
///
/// The token is scoped to `account_id`: the same token value from different
/// accounts is stored and matched independently. Returns `Ok(())` for new
/// tokens (inserted), `Err(IdempotentReplay)` for matching replays,
/// `Err(IdempotentMismatch)` for fingerprint conflicts.
///
/// A token that committed answers from its row, read without a lock, as
/// a replay or a mismatch. Otherwise a send that finds the token held by a
/// concurrent send, one whose transaction has not ended, answers
/// `TransactionInProgress` at once, as the service does, or
/// `IdempotentMismatch` when its fingerprint differs from the holder's.
///
/// The holder of a token is the send that holds the exclusive
/// transaction-scoped advisory lock on the account and token. Every send
/// first takes a shared lock on its request (account, token and
/// fingerprint), which no send takes exclusively, so it never fails and no
/// send masks another. A send that cannot take the token lock reads
/// `pg_locks` once for the backend that holds it and the request locks
/// that backend holds. A request lock of this send means the request in
/// flight is this one (`TransactionInProgress`); a request lock of another
/// fingerprint means it is another (`IdempotentMismatch`). Before it
/// answers from the holder, the send reads the committed row again: a
/// backend that took the token after the first send committed holds it
/// only to read that row, and the row is visible before the first send
/// released the token, so the second read finds it and answers from it.
/// A backend that holds the token lock and no request lock is ending its
/// transaction:
/// PostgreSQL's `LockReleaseAll` releases a backend's locks one lock
/// partition at a time, each under that partition's lock, while
/// `pg_locks` reads every partition at one instant, so a read can fall
/// between the release of the request lock and that of the token lock.
/// The holder takes its request lock before the token lock, so a holder
/// that is not ending always shows its request lock. When the holder is
/// ending, or no backend holds the token lock any more (it ended between
/// the try of the token lock and the read of `pg_locks`), the send starts
/// again; after [`HOLDER_PASSES`] such passes it answers
/// `TransactionInProgress`. The locks end with the holder's transaction,
/// so a send after a commit reads the committed row, and a send after a
/// rollback takes the token and runs. A send that took the token lock runs
/// the token statement, which still replays when the holder committed
/// after the first read.
pub(super) async fn check_idempotency_token_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    let (request_key, token_key) = token_lock_keys(account_id, token, fingerprint);
    for _ in 0..HOLDER_PASSES {
        committed_answer(tx, account_id, token, fingerprint).await?;
        #[cfg(test)]
        test_pause::after_committed_read(token).await;
        sqlx::query("SELECT pg_advisory_xact_lock_shared(hashtextextended($1, $2))")
            .bind(&request_key)
            .bind(TOKEN_LOCK_SEED)
            .execute(&mut **tx)
            .await
            .map_err(db_error)?;
        let taken: bool =
            sqlx::query_scalar("SELECT pg_try_advisory_xact_lock(hashtextextended($1, $2))")
                .bind(&token_key)
                .bind(TOKEN_LOCK_SEED)
                .fetch_one(&mut **tx)
                .await
                .map_err(db_error)?;
        if taken {
            return check_idempotency_token_passes(tx, account_id, token, fingerprint, 3).await;
        }
        let holder = token_holder(tx, &token_key, &request_key).await?;
        // The holder read may be one that took the token after the first
        // send committed, only to read the committed row. The row is
        // visible before that send released the token, so a read after the
        // holder read finds it and answers from it.
        committed_answer(tx, account_id, token, fingerprint).await?;
        match holder {
            Some(Holder::ThisRequest) => return Err(StorageError::TransactionInProgress),
            Some(Holder::OtherRequest) => return Err(StorageError::IdempotentMismatch),
            Some(Holder::Ending) | None => {}
        }
    }
    Err(StorageError::TransactionInProgress)
}

/// A pause a test arms for one token, taken by the next check of the token
/// right after its read of the committed row.
#[cfg(test)]
pub(super) mod test_pause {
    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    use tokio::sync::Notify;

    /// Signalled when the check reaches the pause; the check then waits
    /// for `release`.
    #[derive(Default)]
    pub(in super::super) struct Pause {
        pub(in super::super) reached: Notify,
        pub(in super::super) release: Notify,
    }

    static PAUSES: LazyLock<Mutex<HashMap<String, Arc<Pause>>>> = LazyLock::new(Mutex::default);

    /// Arm the pause for the next check of `token`.
    pub(in super::super) fn arm(token: &str) -> Arc<Pause> {
        let pause = Arc::new(Pause::default());
        PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(token.to_owned(), Arc::clone(&pause));
        pause
    }

    /// Remove the pause armed for `token`, if no check took it.
    pub(in super::super) fn disarm(token: &str) {
        PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(token);
    }

    pub(super) async fn after_committed_read(token: &str) {
        let pause = PAUSES
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(token);
        if let Some(pause) = pause {
            pause.reached.notify_one();
            pause.release.notified().await;
        }
    }
}

/// How long a committed token answers from its row, in seconds: a send
/// within this interval of the row's `created_at` replays or answers
/// `IdempotentMismatch`, and a later one runs as a new request. The token
/// statements bind it through `make_interval`, and the cleanup worker
/// deletes a row once it is older (`workers::TOKEN_CLEANUP_AGE_SECS`).
pub(crate) const TOKEN_WINDOW_SECS: i64 = 600;

/// How many passes a send that lost the token lock makes while the holder
/// it reads in `pg_locks` is ending (no request lock) or gone (its
/// transaction ended before the read).
const HOLDER_PASSES: usize = 4;

/// The answer for a committed row of the token: `IdempotentReplay` for the
/// same fingerprint, `IdempotentMismatch` for another; `Ok(())` when the
/// token has no committed row in the idempotency window.
async fn committed_answer(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    match committed_fingerprint(tx, account_id, token).await? {
        Some((stored, created_at)) if stored == fingerprint => {
            Err(StorageError::IdempotentReplay {
                created_at: Some(created_at),
            })
        }
        Some(_) => Err(StorageError::IdempotentMismatch),
        None => Ok(()),
    }
}

/// The fingerprint and the `created_at` of the committed row of the token,
/// if one is in the idempotency window. `created_at` is read as
/// `TableKeyInfo::creation_date_time` is read (`ddl.rs`): epoch seconds of
/// the `TIMESTAMPTZ`, microseconds.
async fn committed_fingerprint(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
) -> Result<Option<(String, f64)>, StorageError> {
    sqlx::query_as(
        "SELECT fingerprint, EXTRACT(EPOCH FROM created_at)::FLOAT8 FROM idempotency_tokens \
         WHERE account_id = $1 AND token = $2 \
         AND created_at > NOW() - make_interval(secs => $3::integer)",
    )
    .bind(account_id)
    .bind(token)
    .bind(TOKEN_WINDOW_SECS)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)
}

/// What one read of `pg_locks` shows of the backend that holds a token lock.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Holder {
    /// It holds this send's request lock.
    ThisRequest,
    /// It holds a request lock of another fingerprint.
    OtherRequest,
    /// It holds no request lock: its transaction is ending.
    Ending,
}

/// The backend that holds the exclusive lock on `token_key`, by the request
/// locks it holds; `None` when no backend holds the token lock. One read of
/// `pg_locks` gives the holder and its locks. The request locks are the
/// shared transaction-scoped advisory locks of its session: the check takes
/// no other shared advisory lock. `pg_locks` shows a bigint advisory key
/// with its high half in `classid`, its low half in `objid` and `objsubid`
/// 1.
pub(super) async fn token_holder(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    token_key: &str,
    request_key: &str,
) -> Result<Option<Holder>, StorageError> {
    let row: Option<(bool, i64)> = sqlx::query_as(
        r"WITH k AS (
            SELECT hashtextextended($1, $3) AS t, hashtextextended($2, $3) AS r,
                   (SELECT oid FROM pg_database WHERE datname = current_database()) AS db
          ),
          locks AS MATERIALIZED (
            SELECT l.pid, l.mode, l.classid, l.objid FROM pg_locks l, k
            WHERE l.locktype = 'advisory' AND l.database = k.db AND l.objsubid = 1
              AND l.granted
          ),
          holder AS (
            SELECT h.pid FROM locks h, k
            WHERE h.mode = 'ExclusiveLock'
              AND h.classid = ((k.t >> 32) & 4294967295)::oid
              AND h.objid = (k.t & 4294967295)::oid
            LIMIT 1
          )
          SELECT COALESCE(bool_or(
                   l.classid = ((k.r >> 32) & 4294967295)::oid
                   AND l.objid = (k.r & 4294967295)::oid
                 ), false),
                 count(l.pid)
          FROM holder h CROSS JOIN k
          LEFT JOIN locks l ON l.pid = h.pid AND l.mode = 'ShareLock'
          GROUP BY h.pid, k.r",
    )
    .bind(token_key)
    .bind(request_key)
    .bind(TOKEN_LOCK_SEED)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)?;
    Ok(row.map(|(this, requests)| {
        if this {
            Holder::ThisRequest
        } else if requests > 0 {
            Holder::OtherRequest
        } else {
            Holder::Ending
        }
    }))
}

/// The seed of the advisory-lock keys of `ClientRequestToken`s in the data
/// database.
pub(super) const TOKEN_LOCK_SEED: i64 = 0x0045_4454; // 'E', 'D', 'T'

/// The advisory-lock keys of a send: on the account, token and fingerprint,
/// and on the account and token. PostgreSQL text holds no U+0000, so the
/// keys carry the lengths of their fields instead of a separator.
pub(super) fn token_lock_keys(
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> (String, String) {
    (
        format!(
            "request:{}:{account_id}:{}:{fingerprint}:{token}",
            account_id.len(),
            fingerprint.len()
        ),
        format!("token:{}:{account_id}:{token}", account_id.len()),
    )
}

/// [`check_idempotency_token_in_tx`] with at most `passes` runs of the
/// statement, for the tests of the bound.
pub(super) async fn check_idempotency_token_passes(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
    passes: usize,
) -> Result<(), StorageError> {
    for _ in 0..passes {
        // `created_at` is read as `TableKeyInfo::creation_date_time` is read
        // (`ddl.rs`): epoch seconds of the `TIMESTAMPTZ`, microseconds.
        let row: Option<(String, bool, f64)> = sqlx::query_as(
            r"WITH ins AS (
            INSERT INTO idempotency_tokens (account_id, token, fingerprint)
            VALUES ($1, $2, $3)
            ON CONFLICT (account_id, token) DO UPDATE
                SET fingerprint = $3, created_at = NOW()
                WHERE idempotency_tokens.created_at <= NOW() - make_interval(secs => $4::integer)
            RETURNING fingerprint, TRUE AS inserted,
                EXTRACT(EPOCH FROM created_at)::FLOAT8 AS created_epoch
          )
          SELECT fingerprint, inserted, created_epoch FROM ins
          UNION ALL
          SELECT fingerprint, FALSE AS inserted, EXTRACT(EPOCH FROM created_at)::FLOAT8
          FROM idempotency_tokens
          WHERE account_id = $1
            AND token = $2
            AND created_at > NOW() - make_interval(secs => $4::integer)
            AND NOT EXISTS (SELECT 1 FROM ins)
          LIMIT 1",
        )
        .bind(account_id)
        .bind(token)
        .bind(fingerprint)
        .bind(TOKEN_WINDOW_SECS)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?;

        match row {
            Some((_, true, _)) => return Ok(()),
            Some((stored, false, created_at)) if stored == fingerprint => {
                return Err(StorageError::IdempotentReplay {
                    created_at: Some(created_at),
                });
            }
            Some((_, false, _)) => return Err(StorageError::IdempotentMismatch),
            None => {}
        }
    }
    Err(StorageError::Transient(
        "the idempotency token row was neither inserted nor read".to_owned(),
    ))
}

/// Delete the token rows older than `max_age_seconds`; the number deleted.
pub(super) async fn delete_expired_tokens(
    pool: &sqlx::PgPool,
    max_age_seconds: i64,
) -> Result<u64, StorageError> {
    // Cast i64 to integer for PG 15 compat; safe for realistic values (<68 years).
    let result = sqlx::query(
        "DELETE FROM idempotency_tokens WHERE created_at < NOW() - make_interval(secs => $1::integer)",
    )
    .bind(max_age_seconds)
    .execute(pool)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(result.rows_affected())
}
