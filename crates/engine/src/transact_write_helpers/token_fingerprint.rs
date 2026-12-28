// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The fingerprints a `TransactWriteItems` token retry is compared by, and
//! the storage call that compares them.
//!
//! Version 1.2.0 hashed each member as written. This version hashes the
//! meaning of each member (see `canonical`), so for a member with an
//! expression, an expression map, a number spelt other than as stored and
//! the like, the fingerprint that 1.2.0 stored differs from the one this
//! version computes for the same request. A retry is compared with the
//! fingerprint of this version first. When the stored one differs, the
//! retry's 1.2.0 fingerprint is computed, and when that differs from the
//! current one the retry is compared with it as well. A token stored by
//! 1.2.0 then replays an identical retry and a retry with another value
//! answers `IdempotentParameterMismatchException`.

use extenddb_core::types::{ReturnConsumedCapacity, ReturnItemCollectionMetrics};
use extenddb_storage::error::StorageError;
use extenddb_storage::{IdempotencyKey, StorageEngine, TransactWriteImages, TransactWriteOp};
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;

/// The fingerprints of one request under its token: the one this version
/// stores, and what the 1.2.0 one is computed from, only after a mismatch.
pub(crate) struct TokenFingerprints<'a> {
    /// What this version stores and compares first.
    pub(crate) current: String,
    /// The body version 1.2.0 hashed: the request as sent, or for an
    /// `ExecuteTransaction` the members its statements translate to.
    written: &'a Value,
    token: &'a str,
    return_consumed_capacity: ReturnConsumedCapacity,
    return_item_collection_metrics: ReturnItemCollectionMetrics,
}

impl<'a> TokenFingerprints<'a> {
    /// The fingerprints of a request under `token`. `compared` is the body
    /// this version hashes, `written` the body version 1.2.0 hashed.
    pub(crate) fn of(
        compared: &Value,
        written: &'a Value,
        token: &'a str,
        return_consumed_capacity: ReturnConsumedCapacity,
        return_item_collection_metrics: ReturnItemCollectionMetrics,
        limits: &extenddb_core::limits::LimitsConfig,
    ) -> Self {
        let current = super::compute_fingerprint(
            compared,
            token,
            return_consumed_capacity,
            return_item_collection_metrics,
            limits,
        );
        Self {
            current,
            written,
            token,
            return_consumed_capacity,
            return_item_collection_metrics,
        }
    }

    /// What version 1.2.0 stored for the same request, when it is not
    /// `current`.
    pub(crate) fn earlier(&self) -> Option<String> {
        let earlier = fingerprint_as_written(
            self.written,
            self.token,
            self.return_consumed_capacity,
            self.return_item_collection_metrics,
        );
        (earlier != self.current).then_some(earlier)
    }
}

/// The fingerprint version 1.2.0 stored: the keyed hash of `TransactItems`
/// with the members of every object sorted by name and each value as
/// written.
pub(crate) fn fingerprint_as_written(
    body: &Value,
    token: &str,
    return_consumed_capacity: ReturnConsumedCapacity,
    return_item_collection_metrics: ReturnItemCollectionMetrics,
) -> String {
    let mut sorted = body.get("TransactItems").unwrap_or(&Value::Null).clone();
    sorted.sort_all_objects();
    keyed_hash(
        &sorted,
        token,
        return_consumed_capacity,
        return_item_collection_metrics,
    )
}

/// HMAC-SHA256 keyed by `token` over the JSON of `items`, followed by the
/// two Return fields that are not `NONE`, truncated to 16 hex characters.
pub(super) fn keyed_hash(
    items: &Value,
    token: &str,
    return_consumed_capacity: ReturnConsumedCapacity,
    return_item_collection_metrics: ReturnItemCollectionMetrics,
) -> String {
    // serde_json::to_string on a Value is infallible: all Value variants
    // are representable as JSON. Using unwrap_or_default as a defensive fallback.
    let json = serde_json::to_string(items).unwrap_or_default();
    // HMAC-SHA256 accepts any key length, so new_from_slice cannot fail.
    // `InvalidLength` is impossible for HMAC per RFC 2104 (oversized keys are hashed).
    #[allow(clippy::expect_used)]
    let mut mac =
        Hmac::<Sha256>::new_from_slice(token.as_bytes()).expect("HMAC accepts any key length");
    mac.update(json.as_bytes());
    // The items JSON is a complete JSON value, so a suffix that is not JSON
    // cannot coincide with the serialization of another items array.
    match return_consumed_capacity {
        ReturnConsumedCapacity::None => {}
        ReturnConsumedCapacity::Total => mac.update(b"\nReturnConsumedCapacity=TOTAL"),
        ReturnConsumedCapacity::Indexes => mac.update(b"\nReturnConsumedCapacity=INDEXES"),
    }
    match return_item_collection_metrics {
        ReturnItemCollectionMetrics::None => {}
        ReturnItemCollectionMetrics::Size => mac.update(b"\nReturnItemCollectionMetrics=SIZE"),
    }
    let result = mac.finalize().into_bytes();
    hex::encode(&result[..8])
}

/// Run `ops` in one storage transaction, with the token `(account, stored
/// token, fingerprints)` when the request has one. A token whose stored
/// fingerprint is not the current one is compared with the 1.2.0 one, in a
/// second transaction: the first wrote nothing. A token that expires between
/// the two is stored with the 1.2.0 fingerprint, since the storage call
/// stores the fingerprint it compares. Until that token expires, a retry is
/// compared as 1.2.0 compared it: an identical retry replays, and one that
/// writes the same members in another form answers
/// `IdempotentParameterMismatchException`.
pub(crate) async fn transact_write_with_token(
    storage: &dyn StorageEngine,
    ops: &[TransactWriteOp<'_>],
    token: Option<(&str, &str, &TokenFingerprints<'_>)>,
) -> Result<TransactWriteImages, StorageError> {
    let key = |fingerprint| {
        token.map(|(account_id, token, _)| IdempotencyKey {
            account_id,
            token,
            fingerprint,
        })
    };
    let current = token
        .map(|(_, _, f)| f.current.as_str())
        .unwrap_or_default();
    match storage.transact_write_items(ops, key(current)).await {
        Err(StorageError::IdempotentMismatch) => match token.and_then(|(_, _, f)| f.earlier()) {
            Some(earlier) => storage.transact_write_items(ops, key(&earlier)).await,
            None => Err(StorageError::IdempotentMismatch),
        },
        result => result,
    }
}

#[cfg(test)]
mod tests;
