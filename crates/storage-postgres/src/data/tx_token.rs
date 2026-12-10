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
/// `pg_locks` for the backend that holds it: when that backend also holds
/// this send's request lock, the request in flight is this one
/// (`TransactionInProgress`); when a second read, [`HOLDER_RECHECK`]
/// later, still finds the same backend without it, it is another
/// (`IdempotentMismatch`). A backend whose transaction ends releases its
/// locks one at a time, so one read alone can catch the holder of this
/// request between the two releases. The holder takes its request lock before the
/// token lock, so a backend seen holding the token lock already holds its
/// request lock. When no backend holds the token lock any more (its
/// transaction ended between the two reads), the send starts again; after
/// [`HOLDER_PASSES`] such passes it answers `TransactionInProgress`. The
/// locks end with the holder's transaction, so a send after a commit reads
/// the committed row, and a send after a rollback takes the token and runs.
/// A send that took the token lock runs the token statement, which still
/// replays when the holder committed after the first read.
pub(super) async fn check_idempotency_token_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    let (request_key, token_key) = token_lock_keys(account_id, token, fingerprint);
    for _ in 0..HOLDER_PASSES {
        if let Some(stored) = committed_fingerprint(tx, account_id, token).await? {
            return Err(if stored == fingerprint {
                StorageError::IdempotentReplay
            } else {
                StorageError::IdempotentMismatch
            });
        }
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
        match token_holder(tx, &token_key, &request_key).await? {
            Some((_, true)) => return Err(StorageError::TransactionInProgress),
            Some((holder, false)) => {
                // A holder that is ending releases its locks one at a time,
                // so a read can find it holding the token lock after it let
                // go of its request lock. Only a holder still seen without
                // the request lock on a later read carries another request.
                tokio::time::sleep(HOLDER_RECHECK).await;
                if let Some((again, false)) = token_holder(tx, &token_key, &request_key).await?
                    && again == holder
                {
                    return Err(StorageError::IdempotentMismatch);
                }
            }
            None => {}
        }
    }
    Err(StorageError::TransactionInProgress)
}

/// How many times a send that lost the token lock looks again when the
/// holder it lost to has ended before `pg_locks` was read.
const HOLDER_PASSES: usize = 4;

/// The pause before a send reads `pg_locks` again to confirm that the
/// holder carries another request.
const HOLDER_RECHECK: std::time::Duration = std::time::Duration::from_millis(2);

/// The fingerprint of the committed row of the token, if one is in the
/// idempotency window.
async fn committed_fingerprint(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    account_id: &str,
    token: &str,
) -> Result<Option<String>, StorageError> {
    sqlx::query_scalar(
        "SELECT fingerprint FROM idempotency_tokens WHERE account_id = $1 AND token = $2 \
         AND created_at > NOW() - INTERVAL '10 minutes'",
    )
    .bind(account_id)
    .bind(token)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)
}

/// The backend that holds the exclusive lock on `token_key`, and whether it
/// also holds the lock on `request_key`; `None` when no backend holds the
/// token lock. One read of `pg_locks` gives both. `pg_locks` shows a bigint
/// advisory key with its high half in `classid`, its low half in `objid`
/// and `objsubid` 1.
async fn token_holder(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    token_key: &str,
    request_key: &str,
) -> Result<Option<(i32, bool)>, StorageError> {
    sqlx::query_as(
        r"WITH k AS (
            SELECT hashtextextended($1, $3) AS t, hashtextextended($2, $3) AS r,
                   (SELECT oid FROM pg_database WHERE datname = current_database()) AS db
          ),
          locks AS MATERIALIZED (
            SELECT l.pid, l.mode, l.classid, l.objid FROM pg_locks l, k
            WHERE l.locktype = 'advisory' AND l.database = k.db AND l.objsubid = 1
              AND l.granted
          )
          SELECT h.pid, EXISTS (
                   SELECT 1 FROM locks l, k
                   WHERE l.pid = h.pid
                     AND l.classid = ((k.r >> 32) & 4294967295)::oid
                     AND l.objid = (k.r & 4294967295)::oid
                 )
          FROM locks h, k
          WHERE h.mode = 'ExclusiveLock'
            AND h.classid = ((k.t >> 32) & 4294967295)::oid
            AND h.objid = (k.t & 4294967295)::oid
          LIMIT 1",
    )
    .bind(token_key)
    .bind(request_key)
    .bind(TOKEN_LOCK_SEED)
    .fetch_optional(&mut **tx)
    .await
    .map_err(db_error)
}

/// The seed of the advisory-lock keys of `ClientRequestToken`s in the data
/// database.
const TOKEN_LOCK_SEED: i64 = 0x0045_4454; // 'E', 'D', 'T'

/// The advisory-lock keys of a send: on the account, token and fingerprint,
/// and on the account and token. PostgreSQL text holds no U+0000, so the
/// keys carry the lengths of their fields instead of a separator.
fn token_lock_keys(account_id: &str, token: &str, fingerprint: &str) -> (String, String) {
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
        let row: Option<(String, bool)> = sqlx::query_as(
            r"WITH ins AS (
            INSERT INTO idempotency_tokens (account_id, token, fingerprint)
            VALUES ($1, $2, $3)
            ON CONFLICT (account_id, token) DO UPDATE
                SET fingerprint = $3, created_at = NOW()
                WHERE idempotency_tokens.created_at <= NOW() - INTERVAL '10 minutes'
            RETURNING fingerprint, TRUE AS inserted
          )
          SELECT fingerprint, inserted FROM ins
          UNION ALL
          SELECT fingerprint, FALSE AS inserted
          FROM idempotency_tokens
          WHERE account_id = $1
            AND token = $2
            AND created_at > NOW() - INTERVAL '10 minutes'
            AND NOT EXISTS (SELECT 1 FROM ins)
          LIMIT 1",
        )
        .bind(account_id)
        .bind(token)
        .bind(fingerprint)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_error)?;

        match row {
            Some((_, true)) => return Ok(()),
            Some((stored, false)) if stored == fingerprint => {
                return Err(StorageError::IdempotentReplay);
            }
            Some((_, false)) => return Err(StorageError::IdempotentMismatch),
            None => {}
        }
    }
    Err(StorageError::Transient(
        "the idempotency token row was neither inserted nor read".to_owned(),
    ))
}
