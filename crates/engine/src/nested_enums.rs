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
//! the service does. The typed read also stops at a missing member or an
//! enum value outside its set, where the service reads on and refuses a
//! member of the wrong JSON type after it (measured 2026-12-19).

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
    (
        "SSESpecification",
        Structure(&[
            ("Enabled", Flag),
            ("KMSMasterKeyId", Text),
            ("SSEType", Enum),
        ]),
    ),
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
    (
        "LocalSecondaryIndexes",
        List(&[
            ("IndexName", Text),
            ("KeySchema", KEY_SCHEMA),
            ("Projection", PROJECTION),
        ]),
    ),
    ("ResourcePolicy", Text),
    ("Tags", List(&[("Key", Text), ("Value", Text)])),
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

    /// The record, or the `SerializationException` of a member of the wrong
    /// JSON type (see [`wrong_type`]), which the service answers first. The
    /// typed read takes some members as any JSON value and does not read
    /// others, so the check runs on every body (#1660), and beside a
    /// [`table_class_fault`] or a replaced value it also comes first
    /// (measured 2026-12-18 and 2026-12-19). `members` are the members of the
    /// body that [`TABLE`] does not hold.
    fn member_types(self, body: &Value, members: &[(&str, Shape)]) -> Result<Self, DynamoDbError> {
        wrong_type(body, &[TABLE, members]).map_or(Ok(self), Err)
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

/// The `SerializationException` for the first member, at any depth, that the
/// service refuses while it reads the body: a member of the model written
/// with a JSON type other than its own (see [`Shape`]). `model` holds the
/// members of the structure that `value` is. A null member is absent, and a
/// null element of a list is read past (measured 2026-12-29).
fn wrong_type(value: &Value, model: &[&[(&str, Shape)]]) -> Option<DynamoDbError> {
    value.as_object()?.iter().find_map(|(name, member)| {
        let (_, shape) = model.iter().copied().flatten().find(|(n, _)| n == name)?;
        type_fault(shape, member, "Unexpected field type")
    })
}

/// The service's answer to `value` read as `shape`, or `None` when it reads.
/// `scalar` is the text for a string, number or boolean in place of a
/// structure or a list: `Unexpected field type` for a member and
/// `Unexpected value type in payload` for a list element. An object in
/// place of anything else gets `Start of structure or map found where not
/// expected`, and an array no message. A string, number or boolean in place
/// of a string, boolean or number gets `<TYPE>_VALUE cannot be converted to
/// String`, `Boolean` or `Long`, and a string the service does not read as a
/// boolean `Unexpected token received from parser`. Each pair measured twice
/// in us-east-1 on 2026-12-31 (see #1660).
fn type_fault(shape: &Shape, value: &Value, scalar: &str) -> Option<DynamoDbError> {
    let converted = |target: &str| {
        let kind = match value {
            Value::Number(n) if n.is_f64() => "DECIMAL",
            Value::Number(_) => "NUMBER",
            Value::Bool(true) => "TRUE",
            Value::Bool(false) => "FALSE",
            _ => "STRING",
        };
        format!("{kind}_VALUE cannot be converted to {target}")
    };
    let text = match (shape, value) {
        (_, Value::Null)
        | (&Enum | &Text, Value::String(_))
        | (&Number, Value::Number(_))
        | (&Flag, Value::Bool(_)) => return None,
        (&Flag, Value::String(text)) => return crate::query_key_values::boolean_text(text).err(),
        (&Structure(inner), Value::Object(_)) => return wrong_type(value, &[inner]),
        (&List(inner), Value::Array(list)) => {
            return list.iter().find_map(|element| {
                type_fault(
                    &Structure(inner),
                    element,
                    "Unexpected value type in payload",
                )
            });
        }
        (&Texts, Value::Array(list)) => {
            return list
                .iter()
                .find_map(|element| type_fault(&Text, element, scalar));
        }
        (_, Value::Object(_)) => "Start of structure or map found where not expected".to_owned(),
        (_, Value::Array(_)) => String::new(),
        (&Enum | &Text, _) => converted("String"),
        (&Flag, _) => converted("Boolean"),
        (&Number, _) => converted("Long"),
        (&Structure(_) | &List(_) | &Texts, _) => scalar.to_owned(),
    };
    Some(DynamoDbError::SerializationException(text))
}

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "nested_enums_type_text_tests.rs"]
mod type_text_tests;
