// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token of a `TransactWriteItems` whose write was cancelled.

use extenddb_storage::error::StorageError;

use crate::sqlite_util::format_timestamp;
use crate::store::SqliteEngine;

impl SqliteEngine {
    /// Implementation of `DataEngine::record_cancelled_idempotency_token`.
    /// A live row of the token keeps its fingerprint and its time, except the
    /// cancelled row of the same parameters: the service counts the window
    /// again from a send that was cancelled again (measured 2026-12-29: other
    /// parameters 700 s after the first send and 400 s after a second
    /// cancelled send answered the mismatch).
    pub(super) async fn record_cancelled_idempotency_token_impl(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
    ) -> Result<(), StorageError> {
        let _writer = self.write_lock.lock().await;
        let now = time::OffsetDateTime::now_utc();
        sqlx::query(
            "INSERT INTO idempotency_tokens (account_id, token, fingerprint, created_at) \
             VALUES (?, ?, ?, ?) \
             ON CONFLICT (account_id, token) DO UPDATE SET fingerprint = excluded.fingerprint, \
             created_at = excluded.created_at WHERE idempotency_tokens.created_at <= ? \
             OR idempotency_tokens.fingerprint = excluded.fingerprint",
        )
        .bind(account_id)
        .bind(token)
        .bind(extenddb_storage::cancelled_fingerprint(fingerprint))
        .bind(format_timestamp(now))
        .bind(format_timestamp(now - time::Duration::minutes(10)))
        .execute(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tx_helpers::check_idempotency_token_in_tx;
    use crate::store::SqliteEngine;
    use extenddb_storage::error::StorageError;

    const ACCOUNT: &str = "000000000000";

    async fn check(engine: &SqliteEngine, fp: &str, commit: bool) -> Result<(), StorageError> {
        let mut tx = engine.pool.begin().await.expect("tx");
        let r = check_idempotency_token_in_tx(&mut tx, ACCOUNT, "tok", fp).await;
        if commit {
            tx.commit().await.expect("commit");
        } else {
            tx.rollback().await.expect("rollback");
        }
        r
    }

    async fn stored(engine: &SqliteEngine) -> (String, String) {
        sqlx::query_as("SELECT fingerprint, created_at FROM idempotency_tokens WHERE token = 'tok'")
            .fetch_one(&engine.pool)
            .await
            .expect("row")
    }

    #[tokio::test]
    async fn a_cancelled_token_refuses_other_parameters_and_frees_the_same() {
        let dir = tempfile::tempdir().expect("dir");
        let engine =
            crate::test_engine::file_engine(&dir.path().join("c.sqlite"), 1, 0, ACCOUNT).await;
        engine
            .record_cancelled_idempotency_token_impl(ACCOUNT, "tok", "fpA")
            .await
            .expect("record");
        let first = stored(&engine).await;
        assert_eq!(first.0, "cancelled:fpA");

        assert!(matches!(
            check(&engine, "fpB", true).await,
            Err(StorageError::IdempotentMismatch)
        ));
        // A send with the same parameters that is cancelled again rolls back
        // and leaves the cancelled row, and its record counts the window again.
        check(&engine, "fpA", false).await.expect("free");
        assert_eq!(stored(&engine).await, first);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        engine
            .record_cancelled_idempotency_token_impl(ACCOUNT, "tok", "fpA")
            .await
            .expect("record again");
        let again = stored(&engine).await;
        assert_eq!(again.0, "cancelled:fpA");
        assert!(
            crate::sqlite_util::timestamp_epoch_seconds(&again.1)
                > crate::sqlite_util::timestamp_epoch_seconds(&first.1),
            "{again:?} {first:?}"
        );

        check(&engine, "fpA", true).await.expect("commit takes it");
        assert_eq!(stored(&engine).await.0, "fpA");
        assert!(matches!(
            check(&engine, "fpA", true).await,
            Err(StorageError::IdempotentReplay { .. })
        ));
        // A record after a commit keeps the committed row.
        engine
            .record_cancelled_idempotency_token_impl(ACCOUNT, "tok", "fpA")
            .await
            .expect("record after commit");
        assert_eq!(stored(&engine).await.0, "fpA");
    }

    async fn age(engine: &SqliteEngine, seconds: i64) {
        let at = time::OffsetDateTime::now_utc() - time::Duration::seconds(seconds);
        sqlx::query("UPDATE idempotency_tokens SET created_at = ? WHERE token = 'tok'")
            .bind(crate::sqlite_util::format_timestamp(at))
            .execute(&engine.pool)
            .await
            .expect("age the row");
    }

    #[tokio::test]
    async fn a_cancelled_token_refuses_other_parameters_for_ten_minutes() {
        let dir = tempfile::tempdir().expect("dir");
        let engine =
            crate::test_engine::file_engine(&dir.path().join("w.sqlite"), 1, 0, ACCOUNT).await;
        let record =
            |fp: &'static str| engine.record_cancelled_idempotency_token_impl(ACCOUNT, "tok", fp);
        record("fpA").await.expect("record");
        age(&engine, 599).await;
        assert!(matches!(
            check(&engine, "fpB", true).await,
            Err(StorageError::IdempotentMismatch)
        ));
        age(&engine, 601).await;
        check(&engine, "fpB", true)
            .await
            .expect("the window is over");
        assert_eq!(stored(&engine).await.0, "fpB");

        // A record gives way to a row older than the window, and not to a
        // live row of other parameters.
        age(&engine, 601).await;
        record("fpC").await.expect("record over an expired row");
        assert_eq!(stored(&engine).await.0, "cancelled:fpC");
        record("fpD").await.expect("record over a live row");
        assert_eq!(stored(&engine).await.0, "cancelled:fpC");
    }
}
