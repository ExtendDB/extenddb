// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The typed read of a `Query` or `Scan` body.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::read_request;
use serde::de::DeserializeOwned;
use serde_json::Value;

use super::member_fault::member_fault;
use super::{readable_for_read_error, readable_for_shape_check, shape_fault_first};

/// Read `body` as a `T`. When the read fails, the first shape fault of `body`
/// is the answer if the body holds one (see [`shape_fault_first`]), else the
/// value fault chosen by member (see [`member_fault`]), else the error of
/// reading the body with the parts the service cannot read replaced (see
/// [`readable_for_read_error`]). The shape walk skips a value the service
/// cannot read in any member. The service reports a member of the wrong JSON
/// type ahead of a fault the deserializer raises inside an AttributeValue.
/// Measured 2026-12-23 in us-east-1, each body twice, on Query and Scan: an
/// empty `NS`, a duplicate `SS` or `{"NULL": false}` in `ExpressionAttributeValues`,
/// `ExclusiveStartKey`, `KeyConditions`, `QueryFilter` or `ScanFilter`,
/// written ahead of `Limit: "0"`, `Limit: true`, `Select: 5` or
/// `ConsistentRead: 1`, answers `SerializationException` for that member.
///
/// # Errors
///
/// Returns the shape fault as `DynamoDbError::SerializationException`, or the
/// read's error mapped by [`crate::deserialize_error`].
pub(crate) fn read_input<T: DeserializeOwned>(body: &Value) -> Result<T, DynamoDbError> {
    read_request(|| T::deserialize(body)).map_err(|err| {
        let readable = readable_for_shape_check(body);
        let fault = member_fault::<T>(body).unwrap_or_else(|| {
            let for_read = readable_for_read_error(body);
            let read = read_request(|| T::deserialize(&*for_read))
                .err()
                .unwrap_or(err);
            crate::deserialize_error(read)
        });
        shape_fault_first::<T>(&readable, fault)
    })
}

#[cfg(test)]
#[path = "typed_read_tests.rs"]
mod tests;
