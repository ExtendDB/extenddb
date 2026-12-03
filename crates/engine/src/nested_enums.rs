// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `ProjectionType` of each index and the `StreamViewType` of a
//! `CreateTable` or `UpdateTable` body, and its `SSEType` and
//! `KMSMasterKeyId`, which [`crate::validate_enum_fields`] does not reach.
//! Also the `TableClass` of both, which the service refuses with its own
//! sentence.
//!
//! The typed read refuses a value outside its enum with a
//! `SerializationException`. The service answers a `ValidationException`
//! naming each such member, in its own order, once the body is read
//! (measured 2026-11-13, 2026-11-14, 2026-11-17 and 2026-11-18, us-east-1).
//! So [`EnumFaults`] takes the faults out of the body before the read.
//!
//! The typed read takes a structure written as a JSON array and an enum
//! written as a JSON object, which the service refuses while it reads the
//! body (#1106). With a value replaced, such a member would no longer stop
//! the read, so [`EnumFaults`] then refuses it as the service does.

use serde_json::Value;

use extenddb_core::error::{DynamoDbError, validation_errors};

/// The values of `ProjectionType`, in the service's order.
const PROJECTION_TYPES: &[&str] = &["ALL", "INCLUDE", "KEYS_ONLY"];

/// The values of `StreamViewType`, in the service's order.
const STREAM_VIEW_TYPES: &[&str] = &["OLD_IMAGE", "KEYS_ONLY", "NEW_AND_OLD_IMAGES", "NEW_IMAGE"];

/// The values of `SSEType`, in the service's order.
const SSE_TYPES: &[&str] = &["AES256", "KMS"];

/// The values of `TableClass`, in the service's order.
const TABLE_CLASSES: &[&str] = &["STANDARD", "STANDARD_INFREQUENT_ACCESS"];

/// The most characters a `KMSMasterKeyId` may hold.
const KMS_MASTER_KEY_ID_MAX: usize = 2048;

/// The service's answer to a `TableClass` outside its set.
pub(crate) fn table_class_fault(body: &Value) -> Option<DynamoDbError> {
    let sent = body.get("TableClass")?.as_str()?;
    (!TABLE_CLASSES.contains(&sent)).then(|| {
        DynamoDbError::ValidationException(format!(
            "Invalid table-class parameter provided. Please try again with a valid \
             table-class value: [{}].",
            TABLE_CLASSES.join(", ")
        ))
    })
}

/// The most faults one refusal lists, the first ones in the service's order.
/// Its count then says 10 too (measured 2026-12-02 with twelve). The PartiQL
/// request checks keep the same number, in a module behind the `partiql`
/// feature.
const MAX_FAULTS: usize = 10;

/// The members of a `CreateTable` or `UpdateTable` body that the service
/// reads as a structure. The typed read takes `SSESpecification` as any JSON
/// value.
const STRUCTURES: &[&str] = &[
    "Create",
    "Delete",
    "OnDemandThroughput",
    "Projection",
    "ProvisionedThroughput",
    "SSESpecification",
    "StreamSpecification",
    "Update",
    "WarmThroughput",
];

/// The members that the service reads as a list of structures.
const STRUCTURE_LISTS: &[&str] = &[
    "AttributeDefinitions",
    "GlobalSecondaryIndexUpdates",
    "GlobalSecondaryIndexes",
    "KeySchema",
    "LocalSecondaryIndexes",
    "ReplicaUpdates",
    "Tags",
];

/// The members that the service reads as an enum.
const ENUMS: &[&str] = &[
    "AttributeType",
    "BillingMode",
    "KeyType",
    "ProjectionType",
    "SSEType",
    "StreamViewType",
    "TableClass",
    "TableThroughputMode",
];

/// Each member outside its set or over its length: the value sent, the
/// member's path and the constraint it fails.
#[derive(Default)]
pub(crate) struct EnumFaults(Vec<(String, String, String)>);

impl EnumFaults {
    pub(crate) fn create_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.projections(body, "GlobalSecondaryIndexes", false);
        faults.sse_specification(body);
        faults.stream_view_type(body);
        faults.projections(body, "LocalSecondaryIndexes", false);
        faults.member_types(body)
    }

    pub(crate) fn update_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.sse_specification(body);
        faults.projections(body, "GlobalSecondaryIndexUpdates", true);
        faults.stream_view_type(body);
        faults.member_types(body)
    }

    /// The record, or, when it replaced a value, the `SerializationException`
    /// of a member of the wrong JSON type (see [`wrong_type`]), which the
    /// service answers first.
    fn member_types(self, body: &Value) -> Result<Self, DynamoDbError> {
        if self.0.is_empty() {
            return Ok(self);
        }
        wrong_type(body).map_or(Ok(self), Err)
    }

    pub(crate) fn check(&self) -> Result<(), DynamoDbError> {
        if self.0.is_empty() {
            return Ok(());
        }
        let faults: Vec<(&str, &str, &str)> = self
            .0
            .iter()
            .take(MAX_FAULTS)
            .map(|(value, path, constraint)| (value.as_str(), path.as_str(), constraint.as_str()))
            .collect();
        let message = validation_errors(&faults);
        Err(DynamoDbError::ValidationException(message))
    }

    /// The `Projection.ProjectionType` of each element of the list `member`,
    /// or of the `Create` object of each element when `create` is set. The
    /// service names a member in lower camel case.
    fn projections(&mut self, body: &mut Value, member: &str, create: bool) {
        let (pointer, segment) = if create {
            ("/Create/Projection/ProjectionType", ".create")
        } else {
            ("/Projection/ProjectionType", "")
        };
        let path = format!("{}{}", member[..1].to_ascii_lowercase(), &member[1..]);
        let elements = body.get_mut(member).and_then(Value::as_array_mut);
        for (i, element) in elements.into_iter().flatten().enumerate() {
            let at = format!("{path}.{}.member{segment}.projection.projectionType", i + 1);
            self.one_of(element.pointer_mut(pointer), at, PROJECTION_TYPES);
        }
    }

    /// The length of the `KMSMasterKeyId`, which the service counts in
    /// characters, then the `SSEType`.
    fn sse_specification(&mut self, body: &mut Value) {
        if let Some(key) = body
            .pointer("/SSESpecification/KMSMasterKeyId")
            .and_then(Value::as_str)
            && key.chars().count() > KMS_MASTER_KEY_ID_MAX
        {
            self.0.push((
                key.to_owned(),
                "sSESpecification.kMSMasterKeyId".to_owned(),
                format!("Member must have length less than or equal to {KMS_MASTER_KEY_ID_MAX}"),
            ));
        }
        self.one_of(
            body.pointer_mut("/SSESpecification/SSEType"),
            "sSESpecification.sSEType".to_owned(),
            SSE_TYPES,
        );
    }

    fn stream_view_type(&mut self, body: &mut Value) {
        self.one_of(
            body.pointer_mut("/StreamSpecification/StreamViewType"),
            "streamSpecification.streamViewType".to_owned(),
            STREAM_VIEW_TYPES,
        );
    }

    /// A string `value` outside `valid`. The member then holds the first
    /// value of `valid`, so that the read goes on past it.
    fn one_of(&mut self, value: Option<&mut Value>, path: String, valid: &[&str]) {
        if let Some(value) = value
            && let Some(sent) = value.as_str()
            && !valid.contains(&sent)
        {
            let constraint = crate::enum_constraint(valid);
            self.0.push((sent.to_owned(), path, constraint));
            *value = Value::from(valid[0]);
        }
    }
}

/// The `SerializationException` for the first member, at any depth, that the
/// service refuses while it reads the body: a structure that is not a JSON
/// object, an element of a list of structures that is not an object, or an
/// enum that is an object. A null member is absent. The service gives no
/// message for a JSON array in place of a structure, and `Start of structure
/// or map found where not expected` for an object in place of an enum
/// (measured 2026-11-17, 2026-11-18 and 2026-12-02). The text here names the
/// member.
fn wrong_type(value: &Value) -> Option<DynamoDbError> {
    match value {
        Value::Array(elements) => elements.iter().find_map(wrong_type),
        Value::Object(members) => members.iter().find_map(|(name, member)| {
            let name = name.as_str();
            let refused = !member.is_null()
                && ((STRUCTURES.contains(&name) && !member.is_object())
                    || (STRUCTURE_LISTS.contains(&name)
                        && member
                            .as_array()
                            .is_some_and(|list| list.iter().any(|e| !e.is_object())))
                    || (ENUMS.contains(&name) && member.is_object()));
            if refused {
                return Some(DynamoDbError::SerializationException(format!(
                    "Start of structure or map found where not expected: {name}"
                )));
            }
            wrong_type(member)
        }),
        _ => None,
    }
}

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_tests.rs"]
mod tests;
