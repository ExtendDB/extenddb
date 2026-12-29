// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! One more run of a Query or Scan of an index whose key info was older than
//! the table.
//!
//! The key-info cache of one server keeps the key info of a table that
//! another server deleted, or deleted and created again under the same name.
//! An index read with that key info misses the index, drops the cache entry
//! and answers `ResourceNotFoundException` (see the engine's
//! `index_helpers::unresolved_index_error`). The request is then authorized
//! and run once more, on a new read of the table, so it answers for the
//! current table: `ResourceNotFoundException` while that table is missing or
//! `CREATING`, its index once it is `ACTIVE`, and the index refusal when it
//! does not have the index (us-east-1, 2026-12-09). Authorization reads the
//! condition keys from the key info again, so the second run reads the index
//! with the key schema it was authorized with.

use extenddb_core::error::DynamoDbError;
use extenddb_engine::{DispatchResult, OperationContext};
use serde_json::Value;

/// A copy of `input` when the request may need one more run: a Query or a
/// Scan that names an index.
pub(crate) fn input(operation: &str, input: &Value) -> Option<Value> {
    (matches!(operation, "Query" | "Scan") && input.get("IndexName").is_some())
        .then(|| input.clone())
}

/// Whether `result` asks for one more run: the table was not found although
/// authorization did not find it missing.
pub(crate) fn wanted(
    result: &Result<DispatchResult, DynamoDbError>,
    ctx: &OperationContext,
    table: Option<&str>,
) -> bool {
    matches!(result, Err(DynamoDbError::ResourceNotFoundException(_)))
        && table.is_some_and(|t| !matches!(ctx.authorized_key_info.get(t), Some(None)))
}

#[cfg(test)]
pub(crate) mod tests;
