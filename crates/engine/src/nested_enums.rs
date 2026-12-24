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
//! body (#1106), so [`EnumFaults`] refuses them first. The typed read also
//! takes any JSON value for some members of the model, and it does not read
//! others. With a value replaced, a member of the wrong JSON type would then
//! no longer stop the read, so [`EnumFaults`] refuses it as the service
//! does. The typed read also stops at a missing member or an enum value
//! outside its set, where the service reads on and refuses a member of the
//! wrong JSON type after it (measured 2026-12-19).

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
    /// A JSON string that holds one of a set of values.
    Enum,
    /// A JSON string.
    Text,
    /// A JSON array of strings.
    Texts,
    /// A JSON number.
    Number,
    /// A JSON boolean, or a string the service reads as one (see
    /// [`crate::query_key_values::boolean_text`]).
    Flag,
}

use Shape::{Enum, Flag, List, Number, Structure, Text, Texts};

/// A structure whose one member is an index name.
const NAMED: Shape = Structure(&[("IndexName", Text)]);

/// A structure whose one member is a region name.
const REGION: Shape = Structure(&[("RegionName", Text)]);

const PROVISIONED: Shape = Structure(&[
    ("ReadCapacityUnits", Number),
    ("WriteCapacityUnits", Number),
]);

const ON_DEMAND: Shape = Structure(&[
    ("MaxReadRequestUnits", Number),
    ("MaxWriteRequestUnits", Number),
]);

const WARM: Shape = Structure(&[
    ("ReadUnitsPerSecond", Number),
    ("WriteUnitsPerSecond", Number),
]);

/// The throughput overrides of a replica and of its indexes.
const ON_DEMAND_OVERRIDE: Shape = Structure(&[("MaxReadRequestUnits", Number)]);

const PROVISIONED_OVERRIDE: Shape = Structure(&[("ReadCapacityUnits", Number)]);

const KEY_SCHEMA: Shape = List(&[("AttributeName", Text), ("KeyType", Enum)]);

const SSE: Shape = Structure(&[
    ("Enabled", Flag),
    ("KMSMasterKeyId", Text),
    ("SSEType", Enum),
]);

const LSI: Shape = List(&[
    ("IndexName", Text),
    ("KeySchema", KEY_SCHEMA),
    ("Projection", PROJECTION),
]);

const TAGS: Shape = List(&[("Key", Text), ("Value", Text)]);

const PROJECTION: Shape = Structure(&[("NonKeyAttributes", Texts), ("ProjectionType", Enum)]);

/// A `GlobalSecondaryIndexes` element, or the `Create` action of a
/// `GlobalSecondaryIndexUpdates` element.
const INDEX: &[(&str, Shape)] = &[
    ("IndexName", Text),
    ("KeySchema", KEY_SCHEMA),
    ("OnDemandThroughput", ON_DEMAND),
    ("Projection", PROJECTION),
    ("ProvisionedThroughput", PROVISIONED),
    ("WarmThroughput", WARM),
];

/// A `VectorIndexes` element, or the `Create` action of a
/// `VectorIndexUpdates` element.
const VECTOR_INDEX: &[(&str, Shape)] = &[
    ("Dimensions", Number),
    ("DistanceFunction", Enum),
    ("IndexName", Text),
    ("Projection", PROJECTION),
    (
        "SearchSchema",
        List(&[("AttributeName", Text), ("SearchSchemaElementType", Enum)]),
    ),
    ("VectorAttribute", Structure(&[("AttributeName", Text)])),
];

/// The `Create` or `Update` action of a `ReplicaUpdates` element.
const REPLICA: Shape = Structure(&[
    (
        "GlobalSecondaryIndexes",
        List(&[
            ("IndexName", Text),
            ("OnDemandThroughputOverride", ON_DEMAND_OVERRIDE),
            ("ProvisionedThroughputOverride", PROVISIONED_OVERRIDE),
        ]),
    ),
    ("KMSMasterKeyId", Text),
    ("OnDemandThroughputOverride", ON_DEMAND_OVERRIDE),
    ("ProvisionedThroughputOverride", PROVISIONED_OVERRIDE),
    ("RegionName", Text),
    ("TableClassOverride", Enum),
]);

/// The members that a `CreateTable` body and an `UpdateTable` body both
/// have in the public model. `TableThroughputMode` is not in the public
/// model, but the service reads it as an enum in both bodies (measured
/// 2026-12-07). The typed read takes `SSESpecification` as any JSON value.
const TABLE: &[(&str, Shape)] = &[
    (
        "AttributeDefinitions",
        List(&[("AttributeName", Text), ("AttributeType", Enum)]),
    ),
    ("BillingMode", Enum),
    ("DeletionProtectionEnabled", Flag),
    ("GlobalTableSettingsReplicationMode", Enum),
    ("OnDemandThroughput", ON_DEMAND),
    ("ProvisionedThroughput", PROVISIONED),
    ("SSESpecification", SSE),
    (
        "StreamSpecification",
        Structure(&[("StreamEnabled", Flag), ("StreamViewType", Enum)]),
    ),
    ("TableClass", Enum),
    ("TableName", Text),
    ("TableThroughputMode", Enum),
    ("WarmThroughput", WARM),
];

/// The other members of a `CreateTable` body.
const CREATE_TABLE: &[(&str, Shape)] = &[
    ("GlobalSecondaryIndexes", List(INDEX)),
    ("GlobalTableSourceArn", Text),
    ("KeySchema", KEY_SCHEMA),
    ("LocalSecondaryIndexes", LSI),
    ("ResourcePolicy", Text),
    ("Tags", TAGS),
    ("VectorIndexes", List(VECTOR_INDEX)),
];

/// The other members of an `UpdateTable` body.
const UPDATE_TABLE: &[(&str, Shape)] = &[
    ("DisassociationProtectionEnabled", Flag),
    (
        "GlobalSecondaryIndexUpdates",
        List(&[
            ("Create", Structure(INDEX)),
            ("Delete", NAMED),
            (
                "Update",
                Structure(&[
                    ("IndexName", Text),
                    ("OnDemandThroughput", ON_DEMAND),
                    ("ProvisionedThroughput", PROVISIONED),
                    ("WarmThroughput", WARM),
                ]),
            ),
        ]),
    ),
    (
        "GlobalTableWitnessUpdates",
        List(&[("Create", REGION), ("Delete", REGION)]),
    ),
    ("MultiRegionConsistency", Enum),
    (
        "ReplicaUpdates",
        List(&[
            ("Create", REPLICA),
            ("Delete", REGION),
            (
                "Disassociate",
                Structure(&[("DisassociationMode", Enum), ("RegionName", Text)]),
            ),
            ("Update", REPLICA),
        ]),
    ),
    (
        "VectorIndexUpdates",
        List(&[("Create", Structure(VECTOR_INDEX)), ("Delete", NAMED)]),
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
    /// (measured beside a `TableClass` of `BOGUS` on 2026-12-18 and
    /// 2026-12-19). `members` are the members of the body that [`TABLE`] does
    /// not hold.
    fn member_types(self, body: &Value, members: &[(&str, Shape)]) -> Result<Self, DynamoDbError> {
        let fault = wrong_type(body, &[TABLE, members]);
        if self.0.is_empty()
            && table_class_fault(body).is_none()
            && !fault.as_ref().is_some_and(is_read_through)
        {
            return Ok(self);
        }
        fault.map_or(Ok(self), Err)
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
/// with a JSON type other than its own (see [`Shape`]). `model` holds the
/// members of the structure that `value` is. A null member is absent. The
/// service gives no message for a JSON array in place of a structure,
/// `Unexpected field type` for a string in place of a list or a structure,
/// `Start of structure or map found where not expected` for an object in
/// place of an enum or a boolean, `STRING_VALUE cannot be converted to Long`
/// for a string in place of a number, and `Unexpected token received from
/// parser` for a string in place of a boolean that it does not read as one
/// (measured 2026-11-17, 2026-11-18, 2026-12-02, 2026-12-07, 2026-12-14 and
/// 2026-12-19). It gives no message for a JSON array in place of a list
/// element either (measured 2026-12-24). For such a string, for an array in
/// place of a structure or a list element and for an object in place of an
/// enum or a boolean, the text here is the service's. Otherwise it names the
/// member.
fn wrong_type(value: &Value, model: &[&[(&str, Shape)]]) -> Option<DynamoDbError> {
    value.as_object()?.iter().find_map(|(name, member)| {
        let (_, shape) = model.iter().copied().flatten().find(|(n, _)| n == name)?;
        match (shape, member) {
            (_, Value::Null)
            | (&Enum | &Text, Value::String(_))
            | (&Number, Value::Number(_))
            | (&Flag, Value::Bool(_)) => None,
            (&Flag, Value::String(text)) => crate::query_key_values::boolean_text(text).err(),
            (&Texts, Value::Array(list)) if list.iter().all(|v| v.is_string() || v.is_null()) => {
                None
            }
            (&Structure(inner), Value::Object(_)) => wrong_type(member, &[inner]),
            // The entries in order, as the service reads them: it passes a
            // null entry and answers the first fault it meets (measured
            // 2026-12-24).
            (&List(inner), Value::Array(list)) => list.iter().find_map(|entry| match entry {
                Value::Null => None,
                Value::Object(_) => wrong_type(entry, &[inner]),
                Value::Array(_) => Some(DynamoDbError::SerializationException(String::new())),
                _ => Some(crate::serialization_exception(name.clone())),
            }),
            (&Structure(_), Value::Array(_)) => {
                Some(DynamoDbError::SerializationException(String::new()))
            }
            (&Enum | &Flag, Value::Object(_)) => Some(DynamoDbError::SerializationException(
                OBJECT_IN_PLACE.to_owned(),
            )),
            _ => Some(crate::serialization_exception(name.clone())),
        }
    })
}

/// The service's text for a JSON object in place of an enum or a boolean.
const OBJECT_IN_PLACE: &str = "Start of structure or map found where not expected";

/// Whether `fault` is one of [`wrong_type`] that the typed read lets
/// through: a JSON array in place of a structure or of a list element, which
/// it reads as the members in their declaration order, and a JSON object in
/// place of an enum, which it reads as the one key (#1106). The typed read
/// refuses every other member of the wrong JSON type itself.
fn is_read_through(fault: &DynamoDbError) -> bool {
    matches!(fault, DynamoDbError::SerializationException(m) if m.is_empty() || m == OBJECT_IN_PLACE)
}

/// The overrides of a `RestoreTableFromBackup` body.
const RESTORE: &[(&str, Shape)] = &[
    ("BackupArn", Text),
    ("BillingModeOverride", Enum),
    ("GlobalSecondaryIndexOverride", List(INDEX)),
    ("LocalSecondaryIndexOverride", LSI),
    ("OnDemandThroughputOverride", ON_DEMAND),
    ("ProvisionedThroughputOverride", PROVISIONED),
    ("SSESpecificationOverride", SSE),
    ("TargetTableName", Text),
    ("VectorIndexOverride", List(VECTOR_INDEX)),
];

/// The members of a `TagResource` body.
const TAG_RESOURCE: &[(&str, Shape)] = &[("ResourceArn", Text), ("Tags", TAGS)];

/// The `SerializationException` the service answers while it reads a
/// `CreateTable`, `UpdateTable`, `TagResource` or `RestoreTableFromBackup`
/// body with a member that the typed read lets through (see
/// [`is_read_through`]). The service answers it ahead of authorization, the
/// table name, the ARN and the table lookup (measured 2026-12-24 with a
/// caller denied the action), so the HTTP server calls this before it
/// authorizes the request, and each handler calls it before its typed read.
/// The first member of the wrong JSON type in body order answers, so a
/// member that the typed read refuses ahead of it leaves the body to that
/// read. Reads no storage.
// Public for the HTTP server's `serve_request`, not for other users of the
// crate.
#[doc(hidden)]
pub fn check_read_through_members(operation: &str, body: &Value) -> Result<(), DynamoDbError> {
    let model: &[&[(&str, Shape)]] = match operation {
        "CreateTable" => &[TABLE, CREATE_TABLE],
        "UpdateTable" => &[TABLE, UPDATE_TABLE],
        "TagResource" => &[TAG_RESOURCE],
        "RestoreTableFromBackup" => &[RESTORE],
        _ => return Ok(()),
    };
    wrong_type(body, model)
        .filter(is_read_through)
        .map_or(Ok(()), Err)
}

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_tests.rs"]
mod tests;

#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_read_through_tests.rs"]
mod read_through_tests;
