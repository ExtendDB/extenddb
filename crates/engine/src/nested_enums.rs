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

use extenddb_core::error::{DynamoDbError, validation_errors_detected};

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

/// How the service reads a member that [`wrong_types`] checks, with the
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

/// Each member constraint fault of the body: the value sent (`None` for a
/// missing member, which the service writes as `Value null`), the member's
/// path and the constraint it fails. [`crate::table_constraints`] records
/// the faults this module does not.
#[derive(Default)]
pub(crate) struct EnumFaults(pub(crate) Vec<(Option<String>, String, String)>);

impl EnumFaults {
    pub(crate) fn create_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.projections(body, "GlobalSecondaryIndexes", false);
        faults.sse_specification(body);
        faults.stream_view_type(body);
        faults.projections(body, "LocalSecondaryIndexes", false);
        faults.table_members(body);
        faults.create_table_members(body);
        faults.member_types(body, CREATE_TABLE)
    }

    pub(crate) fn update_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.projections(body, "GlobalSecondaryIndexUpdates", true);
        faults.stream_view_type(body);
        faults.table_members(body);
        faults.update_table_members(body);
        faults.member_types(body, UPDATE_TABLE)
    }

    /// The `SerializationException` of an `UpdateTable` member of the wrong
    /// JSON type, whatever else the body holds.
    pub(crate) fn update_table_type_fault(body: &Value) -> Option<DynamoDbError> {
        find_faults(body, &[TABLE, UPDATE_TABLE]).first()
    }

    /// The record, or, when it replaced a value, the body holds a
    /// [`table_class_fault`] or a member the typed read lets through, the
    /// `SerializationException` of the first member of the wrong JSON type
    /// (see [`wrong_types`]), which the service answers first
    /// (measured beside a `TableClass` of `BOGUS` on 2026-12-18 and
    /// 2026-12-19). `members` are the members of the body that [`TABLE`] does
    /// not hold.
    fn member_types(self, body: &Value, members: &[(&str, Shape)]) -> Result<Self, DynamoDbError> {
        let faults = find_faults(body, &[TABLE, members]);
        if self.0.is_empty() && table_class_fault(body).is_none() && !faults.read_through {
            return Ok(self);
        }
        faults.first().map_or(Ok(self), Err)
    }

    pub(crate) fn check(&self) -> Result<(), DynamoDbError> {
        if self.0.is_empty() {
            return Ok(());
        }
        // The first ten faults in the service's order, and the count says 10
        // too (measured 2026-12-02 with twelve enum faults and 2026-12-24
        // with eleven faults of five members).
        let mut faults: Vec<_> = self.0.iter().collect();
        faults.sort_by_cached_key(|fault| crate::table_constraints::member_order(&fault.1));
        let clauses: Vec<String> = faults
            .into_iter()
            .take(crate::request_limits::MAX_PARTS)
            .map(|(value, path, constraint)| match value {
                Some(value) => {
                    format!(
                        "Value '{value}' at '{path}' failed to satisfy constraint: {constraint}"
                    )
                }
                None => {
                    format!("Value null at '{path}' failed to satisfy constraint: {constraint}")
                }
            })
            .collect();
        Err(DynamoDbError::ValidationException(
            validation_errors_detected(&clauses),
        ))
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
        let start = self.0.len();
        let elements = body.get_mut(member).and_then(Value::as_array_mut);
        for (i, element) in elements.into_iter().flatten().enumerate() {
            // Later faults of a long list are never listed; see
            // `crate::table_constraints`.
            if self.0.len() - start >= crate::request_limits::MAX_PARTS {
                break;
            }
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
                Some(key.to_owned()),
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
    pub(crate) fn one_of(&mut self, value: Option<&mut Value>, path: String, valid: &[&str]) {
        if let Some(value) = value
            && let Some(sent) = value.as_str()
            && !valid.contains(&sent)
        {
            let constraint = crate::enum_constraint(valid);
            self.0.push((Some(sent.to_owned()), path, constraint));
            *value = Value::from(valid[0]);
        }
    }
}

/// The members of the wrong JSON type in a body: the service's text for the
/// first, in body order, and whether any of them is one the typed read lets
/// through: a JSON array in place of a structure or of a list element, which
/// it reads as the members in their declaration order, and a JSON object in
/// place of an enum or a boolean, which it reads as the one key (#1106). The
/// typed read refuses every other member of the wrong JSON type itself, and
/// it does not read some members at all.
#[derive(Default)]
struct Faults {
    first: Option<String>,
    read_through: bool,
}

impl Faults {
    /// Record one fault. True once nothing more can change the record.
    fn add(&mut self, read_through: bool, text: impl FnOnce() -> String) -> bool {
        self.first.get_or_insert_with(text);
        self.read_through |= read_through;
        self.read_through
    }

    fn first(self) -> Option<DynamoDbError> {
        self.first.map(DynamoDbError::SerializationException)
    }
}

/// Record each member, at any depth, that the service refuses while it reads
/// the body: a member of the model written with a JSON type other than its
/// own (see [`Shape`]). `model` holds the members of the structure that
/// `value` is. A null member is absent, and a null list entry is passed. True
/// once `faults` is complete. The service answers the first such member in
/// body order with these texts (measured 2026-11-17 to 2026-12-30): no
/// message for a JSON array in place of anything but a list, an object the
/// structure message in place of anything but a structure, `Unexpected field
/// type` for a scalar in place of a list or a structure, `Unexpected value
/// type in payload` for a scalar list entry in place of a structure, and the
/// scalar's kind for a scalar of the wrong kind (see [`scalar_text`]).
fn wrong_types(value: &Value, model: &[&[(&str, Shape)]], faults: &mut Faults) -> bool {
    let Some(members) = value.as_object() else {
        return false;
    };
    members.iter().any(|(name, member)| {
        let Some((_, shape)) = model.iter().copied().flatten().find(|(n, _)| n == name) else {
            return false;
        };
        match (shape, member) {
            (_, Value::Null)
            | (&Enum | &Text, Value::String(_))
            | (&Number, Value::Number(_))
            | (&Flag, Value::Bool(_)) => false,
            (&Flag, Value::String(text)) if crate::query_key_values::reads_as_boolean(text) => {
                false
            }
            (&Flag, Value::String(_)) => {
                faults.add(false, || "Unexpected token received from parser".to_owned())
            }
            (&Structure(inner), Value::Object(_)) => wrong_types(member, &[inner], faults),
            (&Texts, Value::Array(list)) => list
                .iter()
                .filter(|entry| !entry.is_string() && !entry.is_null())
                .any(|entry| faults.add(false, || scalar_text(entry, "String"))),
            // The entries in order, as the service reads them.
            (&List(inner), Value::Array(list)) => list.iter().any(|entry| match entry {
                Value::Null => false,
                Value::Object(_) => wrong_types(entry, &[inner], faults),
                Value::Array(_) => faults.add(true, String::new),
                _ => faults.add(false, || "Unexpected value type in payload".to_owned()),
            }),
            (&Structure(_), Value::Array(_)) => faults.add(true, String::new),
            (&Enum | &Flag, Value::Object(_)) => faults.add(true, || OBJECT_IN_PLACE.to_owned()),
            (&List(_) | &Texts, Value::Object(_)) => {
                faults.add(false, || OBJECT_IN_PLACE.to_owned())
            }
            (&Structure(_) | &List(_) | &Texts, _) => {
                faults.add(false, || "Unexpected field type".to_owned())
            }
            (&Enum | &Text, _) => faults.add(false, || scalar_text(member, "String")),
            (&Flag, _) => faults.add(false, || scalar_text(member, "Boolean")),
            (&Number, _) => faults.add(false, || scalar_text(member, "Long")),
        }
    })
}

/// The service's text for a JSON `value` in place of a scalar of type
/// `target` (`String`, `Long` or `Boolean`).
fn scalar_text(value: &Value, target: &str) -> String {
    let kind = match value {
        Value::Array(_) | Value::Null => return String::new(),
        Value::Object(_) => return OBJECT_IN_PLACE.to_owned(),
        Value::String(_) => "STRING",
        Value::Number(n) if n.is_f64() => "DECIMAL",
        Value::Number(_) => "NUMBER",
        Value::Bool(true) => "TRUE",
        Value::Bool(false) => "FALSE",
    };
    format!("{kind}_VALUE cannot be converted to {target}")
}

/// The `SerializationException` of the first member of the wrong JSON type in
/// a `CreateTable` body, whether or not the typed read checks it.
pub(crate) fn create_table_type_fault(body: &Value) -> Option<DynamoDbError> {
    find_faults(body, &[TABLE, CREATE_TABLE]).first()
}

/// The `SerializationException` of the first member of the wrong JSON type in
/// a `TagResource` body, whether or not the typed read checks it.
pub(crate) fn tag_resource_type_fault(body: &Value) -> Option<DynamoDbError> {
    find_faults(body, &[TAG_RESOURCE]).first()
}

/// The [`Faults`] of `body` against `model`.
fn find_faults(body: &Value, model: &[&[(&str, Shape)]]) -> Faults {
    let mut faults = Faults::default();
    wrong_types(body, model, &mut faults);
    faults
}

/// The service's text for a JSON object in place of an enum or a boolean.
const OBJECT_IN_PLACE: &str = "Start of structure or map found where not expected";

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
/// [`Faults`]). The service answers it ahead of authorization, the
/// table name, the ARN and the table lookup (measured 2026-12-24 with a
/// caller denied the action), so the HTTP server calls this before it
/// authorizes the request, and each handler calls it before its typed read.
/// When any member in the body is one of these, the first member of the
/// wrong JSON type in body order answers, whether or not the typed read
/// checks it: a member the typed read does not read would otherwise hide the
/// fault after it. Reads no storage.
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
    let faults = find_faults(body, model);
    if !faults.read_through {
        return Ok(());
    }
    faults.first().map_or(Ok(()), Err)
}

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_tests.rs"]
mod tests;

#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_read_through_tests.rs"]
mod read_through_tests;
