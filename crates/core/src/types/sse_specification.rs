// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! `SSESpecification`, as a table stores it.
//!
//! DynamoDB reads three members of an `SSESpecification` object, `Enabled`,
//! `SSEType` and `KMSMasterKeyId`, and ignores every other one: measured
//! 2026-12-13, CreateTable with `{"Enabled":true,"Zz":1}` describes the table
//! as `ENABLED`, and with `{"$serde_json::private::RawValue":
//! "{\"Enabled\":true}"}` or `{"Enabled":false,"x":{...}}` as not encrypted.
//! ExtendDB keeps an `SSESpecification` as JSON (CreateTable,
//! `SSESpecificationOverride`, the backup definition) and reports it with
//! [`super::SseDescription::from_specification`]. So an object is reduced to
//! those three members before it is stored, and a stored one is read with
//! every key an ordinary member ([`crate::plain_json`]): a catalog row that
//! holds another member, such as one written by a build that stored the object
//! as sent, reads back and reports as the three members say (#2076).
//!
//! DynamoDB refuses a member value that is an object or an array (measured
//! 2026-12-13, CreateTable and `SSESpecificationOverride`, each of the three
//! members, with and without the key, twice): see [`SseSpecification::refusal`].
//! Other member values are kept as sent. ExtendDB reads only a boolean
//! `Enabled`, as before; how DynamoDB reads the other value types (it reads
//! the string `"true"` as enabled and refuses a number) is not changed here.

use serde::Deserializer;
use serde_json::{Map, Value};

use crate::error::DynamoDbError;

/// The members DynamoDB reads, in the order [`SseSpecification::refusal`]
/// checks them.
const MEMBERS: [&str; 3] = ["Enabled", "SSEType", "KMSMasterKeyId"];

/// The members of an `SSESpecification` object that DynamoDB reads.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SseSpecification {
    /// `Enabled`, as sent.
    pub enabled: Option<Value>,
    /// `SSEType`, as sent.
    pub sse_type: Option<Value>,
    /// `KMSMasterKeyId`, as sent.
    pub kms_master_key_id: Option<Value>,
}

impl SseSpecification {
    /// The three members of `members`. A member that is null is left out, as
    /// an absent one is.
    #[must_use]
    pub fn from_members(mut members: Map<String, Value>) -> Self {
        let [enabled, sse_type, kms_master_key_id] =
            MEMBERS.map(|name| members.remove(name).filter(|v| !v.is_null()));
        Self {
            enabled,
            sse_type,
            kms_master_key_id,
        }
    }

    /// The object with only these members, as it is stored.
    #[must_use]
    pub fn into_value(self) -> Value {
        let mut members = Map::new();
        for (name, value) in
            MEMBERS
                .into_iter()
                .zip([self.enabled, self.sse_type, self.kms_master_key_id])
        {
            if let Some(value) = value {
                members.insert(name.to_owned(), value);
            }
        }
        Value::Object(members)
    }

    /// DynamoDB's answer to `spec` when one of the three members is an
    /// object or an array: `SerializationException`, with the message `Start
    /// of structure or map found where not expected` for an object and no
    /// message for an array. `None` for any other `spec`. When two members are
    /// of those kinds the first in `Enabled`, `SSEType`, `KMSMasterKeyId`
    /// order answers.
    #[must_use]
    pub fn refusal(spec: &Value) -> Option<DynamoDbError> {
        let members = spec.as_object()?;
        MEMBERS.iter().find_map(|name| match members.get(*name) {
            Some(Value::Object(_)) => Some(DynamoDbError::SerializationException(
                "Start of structure or map found where not expected".to_owned(),
            )),
            Some(Value::Array(_)) => Some(DynamoDbError::SerializationException(String::new())),
            _ => None,
        })
    }

    /// `spec` with an object reduced to the three members. A value that is
    /// not an object is returned as it is: the request checks decide what is
    /// refused, and this does not change them.
    #[must_use]
    pub fn normalize(spec: Value) -> Value {
        match spec {
            Value::Object(members) => Self::from_members(members).into_value(),
            other => other,
        }
    }
}

/// Read an optional `SSESpecification` with every key an ordinary member and
/// reduce an object to the three members, for `deserialize_with`. Used for
/// the request members and for stored copies, so a stored copy that holds
/// another member reads as the request would have.
///
/// # Errors
///
/// The deserializer's error for text that is not JSON.
pub fn option<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Ok(crate::plain_json::option(deserializer)?.map(SseSpecification::normalize))
}

/// Read a stored `SSESpecification` text with every key an ordinary member.
///
/// # Errors
///
/// The parser's error for text that is not JSON.
pub fn from_stored_str(text: &str) -> serde_json::Result<Value> {
    crate::plain_json::from_str(text).map(SseSpecification::normalize)
}

#[cfg(test)]
#[path = "sse_specification_tests.rs"]
mod tests;
