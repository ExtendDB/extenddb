// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token of a `TransactWriteItems` whose write was cancelled.

use extenddb_storage::error::StorageError;

use crate::CassandraEngine;

impl CassandraEngine {
    /// Implementation of `DataEngine::record_cancelled_idempotency_token`.
    /// A row of the token keeps its fingerprint and its time. The cancelled
    /// send released the token it reserved, so the row is usually gone and
    /// the window starts again, as the service's does after a send with the
    /// same parameters is cancelled again (measured 2026-12-29).
    pub(super) async fn record_cancelled_idempotency_token_impl(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
    ) -> Result<(), StorageError> {
        let keyspace = self.catalog_keyspace();
        let insert_query = format!(
            "INSERT INTO {keyspace}.idempotency_tokens_by_account \
             (account_id, \"token\", fingerprint, created_at) VALUES (?, ?, ?, ?) IF NOT EXISTS"
        );
        let cancelled = extenddb_storage::cancelled_fingerprint(fingerprint);
        crate::cassandra_util::apply_lwt::<StorageError>(
            &self.session,
            &insert_query,
            cdrs_tokio::query_values!(
                account_id,
                token,
                cancelled.as_str(),
                crate::cassandra_util::now_millis()
            ),
            "record_cancelled_idempotency_token",
        )
        .await?;
        Ok(())
    }
}
