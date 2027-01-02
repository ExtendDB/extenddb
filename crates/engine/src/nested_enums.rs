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
//! body (#1106). It takes any JSON value for some members of the model, and
//! it does not read others. With a value replaced, a member of the wrong JSON
//! type would then no longer stop the read, so [`EnumFaults`] refuses it as
//! the service does. The typed read also stops at a missing member or an
//! enum value outside its set, where the service reads on and refuses a
//! member of the wrong JSON type after it (measured 2026-12-19).

use serde_json::Value;

use extenddb_core::error::{DynamoDbError, validation_errors_detected};
use extenddb_core::validation::{IndexList, NullProjectionType};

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
    /// A JSON array of objects and nulls, the nulls skipped (measured
    /// 2026-12-24, and 2026-12-25 for a restore's index override lists).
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

const ATTRIBUTE_DEFINITION: &[(&str, Shape)] = &[("AttributeName", Text), ("AttributeType", Enum)];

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

/// A `LocalSecondaryIndexes` element.
const LOCAL_INDEX: &[(&str, Shape)] = &[
    ("IndexName", Text),
    ("KeySchema", KEY_SCHEMA),
    ("Projection", PROJECTION),
];

const SSE: Shape = Structure(&[
    ("Enabled", Flag),
    ("KMSMasterKeyId", Text),
    ("SSEType", Enum),
]);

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
    ("AttributeDefinitions", List(ATTRIBUTE_DEFINITION)),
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
    ("LocalSecondaryIndexes", List(LOCAL_INDEX)),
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
pub(crate) struct EnumFaults(
    pub(crate) Vec<(Option<String>, String, String)>,
    Vec<NullProjectionType>,
);

impl EnumFaults {
    pub(crate) fn create_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.projections(body, "GlobalSecondaryIndexes", false);
        faults.sse_specification(body);
        faults.projections(body, "VectorIndexes", false);
        faults.stream_view_type(body);
        faults.projections(body, "LocalSecondaryIndexes", false);
        faults.table_members(body);
        faults.create_table_members(body);
        faults.null_projections_of(body, "LocalSecondaryIndexes", false);
        faults.null_projections_of(body, "GlobalSecondaryIndexes", false);
        faults.null_projections_of(body, "VectorIndexes", false);
        faults.sort_table_members();
        faults.member_types(body, &[TABLE, CREATE_TABLE])
    }

    pub(crate) fn update_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        faults.sse_specification(body);
        faults.projections(body, "GlobalSecondaryIndexUpdates", true);
        faults.stream_view_type(body);
        faults.projections(body, "VectorIndexUpdates", true);
        faults.table_members(body);
        faults.update_table_members(body);
        faults.null_projections_of(body, "GlobalSecondaryIndexUpdates", true);
        faults.null_projections_of(body, "VectorIndexUpdates", true);
        faults.sort_table_members();
        faults.member_types(body, &[TABLE, UPDATE_TABLE])
    }

    /// The faults of a `CreateTable` or `UpdateTable` body in the order the
    /// service lists them (measured 2026-12-24 with eleven faults of five
    /// members). A restore and an import keep the order they record.
    fn sort_table_members(&mut self) {
        let order = crate::table_constraints::member_order;
        self.0.sort_by(|a, b| order(&a.1).cmp(&order(&b.1)));
    }

    /// The `SerializationException` of an `UpdateTable` member of the wrong
    /// JSON type, whatever else the body holds.
    pub(crate) fn update_table_type_fault(body: &Value) -> Option<DynamoDbError> {
        wrong_type(body, &[TABLE, UPDATE_TABLE])
    }

    /// The record, or, when it replaced a value or the body holds a
    /// [`table_class_fault`], the `SerializationException` of a member of the
    /// wrong JSON type (see [`wrong_type`]), which the service answers first
    /// (measured beside a `TableClass` of `BOGUS` on 2026-12-18 and
    /// 2026-12-19, and beside a null `ProjectionType` on 2026-12-25).
    /// `model` holds the members of the body.
    fn member_types(self, body: &Value, model: &[&[(&str, Shape)]]) -> Result<Self, DynamoDbError> {
        if self.is_empty() && table_class_fault(body).is_none() {
            return Ok(self);
        }
        wrong_type(body, model).map_or(Ok(self), Err)
    }

    /// Whether the record holds no fault and no null `ProjectionType`.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty() && self.1.is_empty()
    }

    pub(crate) fn check(&self) -> Result<(), DynamoDbError> {
        if self.0.is_empty() {
            return Ok(());
        }
        // The first ten faults in the service's order, and the count says 10
        // too (measured 2026-12-02 with twelve enum faults).
        let clauses: Vec<String> = self
            .0
            .iter()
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

    /// The indexes whose `ProjectionType` the body sent as null or left out,
    /// which the service refuses with
    /// [`extenddb_core::validation::UNKNOWN_PROJECTION_TYPE_NULL`] after the
    /// member faults (measured 2026-12-25). An index without a `Projection` is
    /// left to the typed read. The member then holds a value that passes the
    /// projection checks, so that the read and the checks before that answer
    /// go on.
    pub(crate) fn null_projections(&self) -> &[NullProjectionType] {
        &self.1
    }

    fn null_projections_of(&mut self, body: &mut Value, member: &str, create: bool) {
        let list = match member {
            "LocalSecondaryIndexes" => IndexList::Local,
            "VectorIndexes" | "VectorIndexUpdates" => IndexList::Vector,
            _ => IndexList::Global,
        };
        let elements = body.get_mut(member).and_then(Value::as_array_mut);
        for (position, element) in elements.into_iter().flatten().enumerate() {
            let element = if create {
                element.get_mut("Create")
            } else {
                Some(element)
            };
            let Some(projection) = element
                .and_then(|e| e.get_mut("Projection"))
                .and_then(Value::as_object_mut)
            else {
                continue;
            };
            if !projection.get("ProjectionType").is_none_or(Value::is_null) {
                continue;
            }
            // The service reads past a null name (measured 2026-12-28:
            // `[null]` answers the null ProjectionType), and the request is
            // refused, so the null names go.
            if let Some(names) = projection
                .get_mut("NonKeyAttributes")
                .and_then(Value::as_array_mut)
            {
                names.retain(|name| !name.is_null());
            }
            let attributes = projection
                .get("NonKeyAttributes")
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty());
            let stand_in = if attributes { "INCLUDE" } else { "KEYS_ONLY" };
            projection.insert("ProjectionType".to_owned(), Value::from(stand_in));
            self.1.push(NullProjectionType { list, position });
        }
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
/// members of the structure that `value` is. A null member is absent. The
/// service gives no message for a JSON array in place of a structure,
/// `Unexpected field type` for a string in place of a list or a structure,
/// `Start of structure or map found where not expected` for an object in
/// place of an enum or a boolean, `STRING_VALUE cannot be converted to Long`
/// for a string in place of a number, and `Unexpected token received from
/// parser` for a string in place of a boolean that it does not read as one
/// (measured 2026-11-17, 2026-11-18, 2026-12-02, 2026-12-07, 2026-12-14 and
/// 2026-12-19). For such a string the text here is the service's. Otherwise
/// it names the member.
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
            // The service skips a null element (measured 2026-12-24).
            (&List(inner), Value::Array(list))
                if list.iter().all(|e| e.is_object() || e.is_null()) =>
            {
                list.iter()
                    .find_map(|element| wrong_type(element, &[inner]))
            }
            _ => Some(crate::serialization_exception(name.clone())),
        }
    })
}

#[cfg(not(target_arch = "wasm32"))]
#[path = "nested_enums_restore_import.rs"]
mod restore_import;

#[cfg(test)]
#[path = "nested_enums_index_tests.rs"]
mod index_tests;

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "nested_enums_tests.rs"]
mod tests;
