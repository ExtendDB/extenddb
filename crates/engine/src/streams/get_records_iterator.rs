// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The service's answer to a `GetRecords` whose `ShardIterator` it cannot use.

use extenddb_core::error::{DynamoDbError, MISSING_SHARD_ITERATOR};
use serde_json::Value;

/// The answer to a `GetRecords` whose `ShardIterator` is absent, null or does
/// not decode: a `Limit` of another JSON type comes first, and a `Limit` that
/// is any JSON number is not checked (measured 2026-12-18 and 2026-12-23,
/// us-east-1). The server gives it before authorization and the handler for
/// an object body without an iterator.
#[must_use]
pub fn get_records_iterator_fault(body: &Value) -> DynamoDbError {
    if let Err(e) = crate::int32_member::read(body.get("Limit")) {
        return e;
    }
    let message = if body.get("ShardIterator").is_none_or(Value::is_null) {
        MISSING_SHARD_ITERATOR
    } else {
        "Invalid ShardIterator"
    };
    DynamoDbError::ValidationException(message.to_owned())
}
