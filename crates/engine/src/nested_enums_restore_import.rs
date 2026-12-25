// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member faults of a `RestoreTableFromBackup` and an `ImportTable`
//! body that the typed read would refuse with a `SerializationException`,
//! in the service's order (measured 2026-12-25, us-east-1).

use serde_json::Value;

use extenddb_core::error::DynamoDbError;

#[cfg(feature = "backup")]
use super::LOCAL_INDEX;
use super::{
    ATTRIBUTE_DEFINITION, EnumFaults, INDEX, KEY_SCHEMA, ON_DEMAND, PROVISIONED, SSE, SSE_TYPES,
    Shape,
};
use Shape::{Enum, List, Structure, Text};

/// The values of `BillingMode`, in the service's order.
const BILLING_MODES: &[&str] = &["PROVISIONED", "PAY_PER_REQUEST"];

/// The values of `InputFormat`, in the service's order.
const INPUT_FORMATS: &[&str] = &["CSV", "ION", "DYNAMODB_JSON"];

/// The values of `InputCompressionType`, in the service's order.
const INPUT_COMPRESSION_TYPES: &[&str] = &["ZSTD", "NONE", "GZIP"];

/// The values of `KeyType`, in the service's order.
const KEY_TYPES: &[&str] = &["HASH", "RANGE"];

/// The values of `AttributeType`, in the service's order.
const ATTRIBUTE_TYPES: &[&str] = &["B", "N", "S"];

#[cfg(feature = "backup")]
const AT_LEAST_ONE: &str = "Member must have value greater than or equal to 1";

/// The members of a `RestoreTableFromBackup` body.
#[cfg(feature = "backup")]
const RESTORE: &[(&str, Shape)] = &[
    ("BackupArn", Text),
    ("BillingModeOverride", Enum),
    ("GlobalSecondaryIndexOverride", Shape::Entries(INDEX)),
    ("LocalSecondaryIndexOverride", Shape::Entries(LOCAL_INDEX)),
    ("OnDemandThroughputOverride", ON_DEMAND),
    ("ProvisionedThroughputOverride", PROVISIONED),
    ("SSESpecificationOverride", SSE),
    ("TargetTableName", Text),
];

/// The members of an `ImportTable` body. `FileSource` is ExtendDB's own and
/// is left to the typed read.
const IMPORT: &[(&str, Shape)] = &[
    ("ClientToken", Text),
    ("InputCompressionType", Enum),
    ("InputFormat", Enum),
    (
        "TableCreationParameters",
        Structure(&[
            ("AttributeDefinitions", List(ATTRIBUTE_DEFINITION)),
            ("BillingMode", Enum),
            ("GlobalSecondaryIndexes", List(INDEX)),
            ("KeySchema", KEY_SCHEMA),
            ("OnDemandThroughput", ON_DEMAND),
            ("ProvisionedThroughput", PROVISIONED),
            ("SSESpecification", SSE),
            ("TableName", Text),
        ]),
    ),
];

impl EnumFaults {
    /// A `ProvisionedThroughputOverride` member below 1, `WriteCapacityUnits`
    /// first, then the `BillingModeOverride`, then the `ProjectionType` of
    /// each LSI override, then of each GSI override, of a
    /// `RestoreTableFromBackup` body. The service lists them in one message
    /// after the checks of the target name and the shape of the backup ARN,
    /// and before the rest of the backup ARN checks. A member of the wrong
    /// JSON type answers first.
    #[cfg(feature = "backup")]
    pub(crate) fn restore_overrides(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        for member in ["WriteCapacityUnits", "ReadCapacityUnits"] {
            if let Some(units) = body
                .get("ProvisionedThroughputOverride")
                .and_then(|t| t.get(member))
                .and_then(Value::as_i64)
                .filter(|units| *units < 1)
            {
                let path = format!("provisionedThroughputOverride.{}", lower_camel(member));
                faults
                    .0
                    .push((units.to_string(), path, AT_LEAST_ONE.to_owned()));
            }
        }
        let before = faults.0.len();
        faults.one_of(
            body.get_mut("BillingModeOverride"),
            "billingModeOverride".to_owned(),
            BILLING_MODES,
        );
        // No override in place of the value: a PROVISIONED one would bring
        // the throughput refusals of the parse ahead of the faults.
        if faults.0.len() > before
            && let Some(billing) = body.get_mut("BillingModeOverride")
        {
            *billing = Value::Null;
        }
        faults.projections(body, "LocalSecondaryIndexOverride", false);
        faults.projections(body, "GlobalSecondaryIndexOverride", false);
        faults.member_types(body, &[RESTORE])
    }

    /// The `ProjectionType` of each GSI, the `BillingMode`, the `SSEType`,
    /// each `AttributeType` and each `KeyType` of the
    /// `TableCreationParameters` of an `ImportTable` body, then its
    /// `InputCompressionType` and `InputFormat`. A member of the wrong JSON
    /// type answers first. A GSI with a null or missing `ProjectionType` is
    /// recorded as in `create_table`.
    pub(crate) fn import_table(body: &mut Value) -> Result<Self, DynamoDbError> {
        let mut faults = Self::default();
        if let Some(params) = body.get_mut("TableCreationParameters") {
            let start = faults.0.len();
            faults.projections(params, "GlobalSecondaryIndexes", false);
            faults.one_of(
                params.get_mut("BillingMode"),
                "billingMode".to_owned(),
                BILLING_MODES,
            );
            faults.one_of(
                params.pointer_mut("/SSESpecification/SSEType"),
                "sSESpecification.sSEType".to_owned(),
                SSE_TYPES,
            );
            faults.list_enum(
                params,
                "AttributeDefinitions",
                "AttributeType",
                ATTRIBUTE_TYPES,
            );
            faults.list_enum(params, "KeySchema", "KeyType", KEY_TYPES);
            for (_, path, _) in &mut faults.0[start..] {
                path.insert_str(0, "tableCreationParameters.");
            }
            faults.null_projections_of(params, "GlobalSecondaryIndexes", false);
        }
        faults.one_of(
            body.get_mut("InputCompressionType"),
            "inputCompressionType".to_owned(),
            INPUT_COMPRESSION_TYPES,
        );
        faults.one_of(
            body.get_mut("InputFormat"),
            "inputFormat".to_owned(),
            INPUT_FORMATS,
        );
        faults.member_types(body, &[IMPORT])
    }

    /// The string `field` of each element of the list `member` outside `valid`.
    fn list_enum(&mut self, body: &mut Value, member: &str, field: &str, valid: &[&str]) {
        let elements = body.get_mut(member).and_then(Value::as_array_mut);
        for (i, element) in elements.into_iter().flatten().enumerate() {
            let path = format!(
                "{}.{}.member.{}",
                lower_camel(member),
                i + 1,
                lower_camel(field)
            );
            self.one_of(element.get_mut(field), path, valid);
        }
    }
}

/// A member name as the service writes it in a path.
fn lower_camel(member: &str) -> String {
    format!("{}{}", member[..1].to_ascii_lowercase(), &member[1..])
}
