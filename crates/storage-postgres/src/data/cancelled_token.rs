// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token of a `TransactWriteItems` whose write was cancelled.

use extenddb_storage::error::StorageError;

use crate::PostgresEngine;

impl PostgresEngine {
    /// Implementation of `DataEngine::record_cancelled_idempotency_token`.
    /// A live row of the token keeps its fingerprint and its time, except the
    /// cancelled row of the same parameters, whose window starts again, as
    /// the service's does (measured 2026-12-29).
    pub(super) async fn record_cancelled_idempotency_token_impl(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
    ) -> Result<(), StorageError> {
        record_cancelled(&self.data_pool, account_id, token, fingerprint).await
    }
}

/// Store the token with the cancelled form of `fingerprint` on `pool`.
pub(super) async fn record_cancelled(
    pool: &sqlx::PgPool,
    account_id: &str,
    token: &str,
    fingerprint: &str,
) -> Result<(), StorageError> {
    {
        sqlx::query(
            r"INSERT INTO idempotency_tokens (account_id, token, fingerprint)
              VALUES ($1, $2, $3)
              ON CONFLICT (account_id, token) DO UPDATE
                  SET fingerprint = $3, created_at = NOW()
                  WHERE idempotency_tokens.created_at <= NOW() - INTERVAL '10 minutes'
                     OR idempotency_tokens.fingerprint = $3",
        )
        .bind(account_id)
        .bind(token)
        .bind(extenddb_storage::cancelled_fingerprint(fingerprint))
        .execute(pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "cancelled_token_tests.rs"]
mod tests;
