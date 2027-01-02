// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! CreateTable's checks on the table an `ImportTable` creates.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::CreateTableInput;
use extenddb_core::validation::{
    NullProjectionType, validate_create_table_with_null_projections, validate_index_name,
};

/// CreateTable's checks on the table an import creates, with the answers
/// ImportTable gives (measured 2026-12-04 and 2026-12-08): a table name of the
/// wrong length has its own sentence, a member constraint names the member
/// under `tableCreationParameters`, and the other refusals are CreateTable's.
/// The service writes a refused value unchanged, so the checks whose clauses
/// carry a request string, the table name and the index names, are run here
/// with their import locations, in CreateTable's order. The prefix is then
/// added only to model-form messages other than the key schema length clause,
/// whose remaining values are numbers.
pub(super) fn validate_table_creation_parameters(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    null_projections: &[NullProjectionType],
) -> Result<(), DynamoDbError> {
    crate::backup_requests::check_restore_table_name(
        &input.table_name,
        "tableCreationParameters.tableName",
        (limits.min_table_name_length, limits.max_table_name_length),
    )?;
    for (position, gsi) in input.global_secondary_indexes.iter().flatten().enumerate() {
        validate_index_name(
            &gsi.index_name,
            &format!(
                "tableCreationParameters.globalSecondaryIndexes.{}.member.indexName",
                position + 1
            ),
        )?;
    }
    validate_create_table_with_null_projections(input, limits, null_projections).map_err(
        |e| match e {
            DynamoDbError::ValidationException(m)
                if m.trim_start_matches(|c: char| c.is_ascii_digit())
                    .starts_with(" validation error")
                    && !m.ends_with(KEY_SCHEMA_LENGTH) =>
            {
                DynamoDbError::ValidationException(prefix_member_locations(&m))
            }
            other => other,
        },
    )
}

/// The end of CreateTable's key schema length clause, which carries the
/// attribute names and which the service leaves at a bare `keySchema`
/// (measured 2026-12-04).
const KEY_SCHEMA_LENGTH: &str = "' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 2";

/// Puts `tableCreationParameters.` before the location of each clause of a
/// model-form message whose values hold no quote.
fn prefix_member_locations(message: &str) -> String {
    message.replace(" at '", " at 'tableCreationParameters.")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checked(tcp: serde_json::Value) -> Result<(), DynamoDbError> {
        let tcp = serde_json::from_value(tcp).expect("parameters");
        validate_table_creation_parameters(
            &super::super::create_table_input_from_params(&tcp),
            &LimitsConfig::default(),
            &[],
        )
    }

    fn refusal(tcp: serde_json::Value) -> String {
        match checked(tcp) {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    fn on_demand(name: &str, gsis: serde_json::Value) -> serde_json::Value {
        serde_json::json!({
            "TableName": name,
            "AttributeDefinitions": [
                { "AttributeName": "pk", "AttributeType": "S" },
                { "AttributeName": "g", "AttributeType": "S" }
            ],
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexes": gsis
        })
    }

    fn index(name: &str) -> serde_json::Value {
        serde_json::json!({
            "IndexName": name,
            "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" }
        })
    }

    /// The answers of ImportTable, measured on 2026-12-04.
    #[test]
    fn the_creation_parameters_get_create_tables_checks_in_import_words() {
        let length = "TableName must be at least 3 characters long and at most 255 \
                      characters long";
        for name in [String::new(), "ab".to_owned(), "a".repeat(256)] {
            assert_eq!(
                refusal(on_demand(&name, serde_json::json!([index("gsi1")]))),
                length
            );
        }
        assert_eq!(
            refusal(on_demand("ok-table", serde_json::json!([index("ab")]))),
            "1 validation error detected: Value 'ab' at \
             'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to \
             satisfy constraint: Member must have length greater than or equal to 3"
        );
        assert_eq!(
            refusal(on_demand(
                "ok-table",
                serde_json::json!([index("gsi1"), index("gsi1")])
            )),
            "One or more parameter values were invalid: Duplicate index name: gsi1"
        );
        assert!(checked(on_demand("ok-table", serde_json::json!([index("gsi1")]))).is_ok());
    }

    /// ImportTable reaches `validate_create_table` (#1581), so it refuses a key
    /// schema that names one attribute twice, as CreateTable does (#1509). The
    /// answer on the real service for ImportTable is not measured.
    #[test]
    fn a_key_schema_naming_an_attribute_twice_is_refused() {
        let mut twice = index("gsi1");
        twice["KeySchema"] = serde_json::json!([
            { "AttributeName": "g", "KeyType": "HASH" },
            { "AttributeName": "g", "KeyType": "HASH" }
        ]);
        assert_eq!(
            refusal(on_demand("ok-table", serde_json::json!([twice]))),
            "The KeySchema contains multiple key attributes with the same name"
        );
    }

    /// Only the location is prefixed: a refused value keeps its text, and the
    /// key schema length clause keeps `keySchema` (measured 2026-12-04).
    #[test]
    fn the_prefix_goes_before_the_location_only() {
        assert_eq!(
            refusal(on_demand(
                "ok-table",
                serde_json::json!([index("x' at 'y")])
            )),
            "1 validation error detected: Value 'x' at 'y' at \
             'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to \
             satisfy constraint: Member must satisfy regular expression pattern: \
             [a-zA-Z0-9_.-]+"
        );
        // Measured 2026-12-08: the service writes a value that holds a whole
        // clause unchanged, and prefixes only the real location.
        for name in [
            "a' at 'b' failed to satisfy constraint: c",
            "x' at 'tableName' failed to satisfy constraint: Member must have length greater \
             than or equal to 3",
        ] {
            assert_eq!(
                refusal(on_demand("ok-table", serde_json::json!([index(name)]))),
                format!(
                    "1 validation error detected: Value '{name}' at \
                     'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed \
                     to satisfy constraint: Member must satisfy regular expression pattern: \
                     [a-zA-Z0-9_.-]+"
                )
            );
        }
        // A sentence that is not model form keeps a request string as it is.
        let mut undefined = on_demand("ok-table", serde_json::json!(null));
        undefined["KeySchema"] = serde_json::json!([
            { "AttributeName": "k detected: Value 'v' at 'w", "KeyType": "HASH" }
        ]);
        let tcp = serde_json::from_value(undefined.clone()).expect("parameters");
        let input = super::super::create_table_input_from_params(&tcp);
        match extenddb_core::validation::validate_create_table(&input, &LimitsConfig::default()) {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(refusal(undefined), m),
            other => panic!("expected ValidationException, got {other:?}"),
        }
        let mut three_keys = on_demand("ok-table", serde_json::json!(null));
        three_keys["AttributeDefinitions"] = serde_json::json!([
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": "b", "AttributeType": "S" },
            { "AttributeName": "x' at 'y' failed to satisfy constraint: z", "AttributeType": "S" }
        ]);
        three_keys["KeySchema"] = serde_json::json!([
            { "AttributeName": "pk", "KeyType": "HASH" },
            { "AttributeName": "b", "KeyType": "RANGE" },
            { "AttributeName": "x' at 'y' failed to satisfy constraint: z", "KeyType": "RANGE" }
        ]);
        let m = refusal(three_keys);
        assert!(
            m.contains("attributeName=x' at 'y' failed to satisfy constraint: z,"),
            "{m}"
        );
        assert!(
            m.ends_with(
                "' at 'keySchema' failed to satisfy constraint: Member must have length \
                 less than or equal to 2"
            ),
            "{m}"
        );
        assert_eq!(
            prefix_member_locations(
                "2 validation errors detected: Value 'ab' at 'a.indexName' failed to satisfy \
                 constraint: X; Value '0' at 'b' failed to satisfy constraint: Y"
            ),
            "2 validation errors detected: Value 'ab' at \
             'tableCreationParameters.a.indexName' failed to satisfy constraint: X; \
             Value '0' at 'tableCreationParameters.b' failed to satisfy constraint: Y"
        );
    }
}
