// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `ProjectionType` of each index and the `StreamViewType` of a
//! `CreateTable` or `UpdateTable` body, and the `SSEType` and
//! `KMSMasterKeyId` of a `CreateTable` body, which
//! [`crate::validate_enum_fields`] does not reach. Also the `TableClass` of
//! both, which the service refuses with its own sentence.
//!
//! The typed read refuses a value outside its enum with a
//! `SerializationException`. The service answers a `ValidationException`
//! naming each such member, in its own order, once the body is read
//! (measured 2026-11-13, 2026-11-14, 2026-11-17 and 2026-11-18, us-east-1).
//! So [`EnumFaults`] takes the faults out of the body before the read.
//!
//! The typed read takes a structure written as a JSON array and an enum
//! written as a JSON object, which the service refuses while it reads the
//! body (#1106). It takes any JSON value for some members of the model, and
//! it does not read others. With a value replaced, a member of the wrong JSON
//! type would then no longer stop the read, so [`EnumFaults`] refuses it as
//! the service does.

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

/// How the service reads a member that [`wrong_type`] checks, with the
/// members it checks inside it. The service skips a member that the model
/// of its structure does not have, with all that the member holds (measured
/// 2026-12-07), so a name is checked only where the model has it.
enum Shape {
    /// A JSON object.
    Structure(&'static [(&'static str, Shape)]),
    /// A JSON array of objects.
    List(&'static [(&'static str, Shape)]),
    /// A JSON string.
    Enum,
}

use Shape::{Enum, List, Structure};

/// A structure with no member that [`wrong_type`] checks.
const STRUCTURE: Shape = Structure(&[]);

const KEY_SCHEMA: Shape = List(&[("KeyType", Enum)]);

const PROJECTION: Shape = Structure(&[("ProjectionType", Enum)]);

/// A `GlobalSecondaryIndexes` element, or the `Create` action of a
/// `GlobalSecondaryIndexUpdates` element.
const INDEX: &[(&str, Shape)] = &[
    ("KeySchema", KEY_SCHEMA),
    ("OnDemandThroughput", STRUCTURE),
    ("Projection", PROJECTION),
    ("ProvisionedThroughput", STRUCTURE),
    ("WarmThroughput", STRUCTURE),
];

/// A `VectorIndexes` element, or the `Create` action of a
/// `VectorIndexUpdates` element.
const VECTOR_INDEX: &[(&str, Shape)] = &[
    ("DistanceFunction", Enum),
    ("Projection", PROJECTION),
    ("SearchSchema", List(&[("SearchSchemaElementType", Enum)])),
    ("VectorAttribute", STRUCTURE),
];

/// The `Create` or `Update` action of a `ReplicaUpdates` element.
const REPLICA: Shape = Structure(&[
    (
        "GlobalSecondaryIndexes",
        List(&[
            ("OnDemandThroughputOverride", STRUCTURE),
            ("ProvisionedThroughputOverride", STRUCTURE),
        ]),
    ),
    ("OnDemandThroughputOverride", STRUCTURE),
    ("ProvisionedThroughputOverride", STRUCTURE),
    ("TableClassOverride", Enum),
]);

/// The members that a `CreateTable` body and an `UpdateTable` body both
/// have in the public model and that hold a structure, a list of structures
/// or an enum. `TableThroughputMode` is not in the public model, but the
/// service reads it as an enum in both bodies (measured 2026-12-07). The
/// typed read takes `SSESpecification` as any JSON value.
const TABLE: &[(&str, Shape)] = &[
    ("AttributeDefinitions", List(&[("AttributeType", Enum)])),
    ("BillingMode", Enum),
    ("GlobalTableSettingsReplicationMode", Enum),
    ("OnDemandThroughput", STRUCTURE),
    ("ProvisionedThroughput", STRUCTURE),
    ("SSESpecification", Structure(&[("SSEType", Enum)])),
    (
        "StreamSpecification",
        Structure(&[("StreamViewType", Enum)]),
    ),
    ("TableClass", Enum),
    ("TableThroughputMode", Enum),
    ("WarmThroughput", STRUCTURE),
];

/// The other members of a `CreateTable` body.
const CREATE_TABLE: &[(&str, Shape)] = &[
    ("GlobalSecondaryIndexes", List(INDEX)),
    ("KeySchema", KEY_SCHEMA),
    (
        "LocalSecondaryIndexes",
        List(&[("KeySchema", KEY_SCHEMA), ("Projection", PROJECTION)]),
    ),
    ("Tags", List(&[])),
    ("VectorIndexes", List(VECTOR_INDEX)),
];

/// The other members of an `UpdateTable` body.
const UPDATE_TABLE: &[(&str, Shape)] = &[
    (
        "GlobalSecondaryIndexUpdates",
        List(&[
            ("Create", Structure(INDEX)),
            ("Delete", STRUCTURE),
            (
                "Update",
                Structure(&[
                    ("OnDemandThroughput", STRUCTURE),
                    ("ProvisionedThroughput", STRUCTURE),
                    ("WarmThroughput", STRUCTURE),
                ]),
            ),
        ]),
    ),
    (
        "GlobalTableWitnessUpdates",
        List(&[("Create", STRUCTURE), ("Delete", STRUCTURE)]),
    ),
    ("MultiRegionConsistency", Enum),
    (
        "ReplicaUpdates",
        List(&[
            ("Create", REPLICA),
            ("Delete", STRUCTURE),
            ("Update", REPLICA),
        ]),
    ),
    (
        "VectorIndexUpdates",
        List(&[("Create", Structure(VECTOR_INDEX)), ("Delete", STRUCTURE)]),
    ),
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
        faults.member_types(body, CREATE_TABLE)
    }

    pub(crate) fn update_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.projections(body, "GlobalSecondaryIndexUpdates", true);
        faults.stream_view_type(body);
        faults.member_types(body, UPDATE_TABLE)
    }

    /// The record, or, when it replaced a value or the body holds a
    /// [`table_class_fault`], the `SerializationException` of a member of the
    /// wrong JSON type (see [`wrong_type`]), which the service answers first
    /// (measured beside a `TableClass` of `BOGUS` on 2026-12-18). `members`
    /// are the members of the body that [`TABLE`] does not hold.
    fn member_types(self, body: &Value, members: &[(&str, Shape)]) -> Result<Self, DynamoDbError> {
        if self.0.is_empty() && table_class_fault(body).is_none() {
            return Ok(self);
        }
        wrong_type(body, &[TABLE, members]).map_or(Ok(self), Err)
    }

    pub(crate) fn check(&self) -> Result<(), DynamoDbError> {
        if self.0.is_empty() {
            return Ok(());
        }
        // The first ten faults in the service's order, and the count says 10
        // too (measured 2026-12-02 with twelve enum faults).
        let faults: Vec<(&str, &str, &str)> = self
            .0
            .iter()
            .take(crate::request_limits::MAX_PARTS)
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

    /// The length of the `KMSMasterKeyId`, 1 to [`KMS_MASTER_KEY_ID_MAX`]
    /// characters as the service counts them, then the `SSEType`.
    fn sse_specification(&mut self, body: &mut Value) {
        if let Some(key) = body
            .pointer("/SSESpecification/KMSMasterKeyId")
            .and_then(Value::as_str)
            && let Some(constraint) =
                crate::request_limits::length_constraint(key, KMS_MASTER_KEY_ID_MAX)
        {
            self.0.push((
                key.to_owned(),
                "sSESpecification.kMSMasterKeyId".to_owned(),
                constraint,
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
/// service refuses while it reads the body: a member of the model written
/// with a JSON type other than its own. That is a structure that is not a
/// JSON object, a list of structures that is not a JSON array of objects, or
/// an enum that is not a JSON string. `model` holds the members of the
/// structure that `value` is (see [`Shape`]). A null member is absent. A
/// member of another kind, such as a string, a number or a boolean, has no
/// entry in the tables, so its JSON type is not checked here. The service
/// gives no message for a JSON array in place of a structure, `Unexpected
/// field type` for a string in place of a list or a structure, and `Start of
/// structure or map found where not expected` for an object in place of an
/// enum (measured 2026-11-17, 2026-11-18, 2026-12-02 and 2026-12-07). The
/// text here names the member.
fn wrong_type(value: &Value, model: &[&[(&str, Shape)]]) -> Option<DynamoDbError> {
    value.as_object()?.iter().find_map(|(name, member)| {
        let (_, shape) = model.iter().copied().flatten().find(|(n, _)| n == name)?;
        match (shape, member) {
            (_, Value::Null) | (&Enum, Value::String(_)) => None,
            (&Structure(inner), Value::Object(_)) => wrong_type(member, &[inner]),
            (&List(inner), Value::Array(list)) if list.iter().all(Value::is_object) => list
                .iter()
                .find_map(|element| wrong_type(element, &[inner])),
            _ => Some(crate::serialization_exception(name.clone())),
        }
    })
}

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_tests.rs"]
mod tests;
