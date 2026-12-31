// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The token of a `TransactWriteItems` whose write was cancelled.

use extenddb_storage::error::StorageError;
use mongodb::bson::{DateTime, Document, doc};

use crate::MongoEngine;
use crate::data_engine::is_duplicate_key;

impl MongoEngine {
    /// Implementation of `DataEngine::record_cancelled_idempotency_token`.
    /// A live row of the token keeps its fingerprint and its time, except the
    /// cancelled row of the same parameters, whose window starts again, as
    /// the service's does (measured 2026-12-29). The filter matches only an
    /// expired row or that cancelled row, so the upsert of a token with
    /// another live row fails on the unique index.
    pub(crate) async fn record_cancelled_idempotency_token_impl(
        &self,
        account_id: &str,
        token: &str,
        fingerprint: &str,
    ) -> Result<(), StorageError> {
        let now = DateTime::now();
        let cutoff = DateTime::from_millis(now.timestamp_millis() - 600_000);
        let cancelled = extenddb_storage::cancelled_fingerprint(fingerprint);
        let result = self
            .data_db
            .collection::<Document>("idempotency_tokens")
            .update_one(
                doc! {
                    "account_id": account_id,
                    "token": token,
                    "$or": [{ "created_at": { "$lte": cutoff } }, { "fingerprint": cancelled.as_str() }],
                },
                doc! { "$set": { "fingerprint": cancelled.as_str(), "created_at": now } },
            )
            .upsert(true)
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(e) if is_duplicate_key(&e) => Ok(()),
            Err(e) => Err(StorageError::Internal(e.to_string())),
        }
    }
}
