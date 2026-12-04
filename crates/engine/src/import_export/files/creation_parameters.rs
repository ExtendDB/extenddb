// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! CreateTable's checks on the table an `ImportTable` creates.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::CreateTableInput;
use extenddb_core::validation::validate_create_table;

/// CreateTable's checks on the table an import creates, with the answers
/// ImportTable gives (measured 2026-12-04): a table name of the wrong length
/// has its own sentence, a member constraint names the member under
/// `tableCreationParameters`, and the other refusals are CreateTable's.
pub(super) fn validate_table_creation_parameters(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    crate::backup_requests::check_length_first_table_name(
        &input.table_name,
        "tableCreationParameters.tableName",
        (limits.min_table_name_length, limits.max_table_name_length),
    )?;
    validate_create_table(input, limits).map_err(|e| match e {
        DynamoDbError::ValidationException(m) if m.contains(" detected: Value '") => {
            DynamoDbError::ValidationException(prefix_member_locations(&m))
        }
        other => other,
    })
}

/// Puts `tableCreationParameters.` before the location of each clause of a
/// model-form message, and nowhere inside a refused value. The service leaves
/// the key schema length clause at a bare `keySchema` (measured 2026-12-04).
// shortcut: a refused value that itself holds "' failed to satisfy constraint"
// is not told apart from a clause end; revisit if a value can hold a quote.
fn prefix_member_locations(message: &str) -> String {
    const AT: &str = "' at '";
    const END: &str = "' failed to satisfy constraint";
    let mut out = String::with_capacity(message.len() + 48);
    let mut rest = message;
    while let Some(end) = rest.find(END) {
        let clause = &rest[..end];
        match clause.rfind(AT).map(|at| at + AT.len()) {
            Some(location) if &clause[location..] != "keySchema" => {
                out.push_str(&clause[..location]);
                out.push_str("tableCreationParameters.");
                out.push_str(&clause[location..]);
            }
            _ => out.push_str(clause),
        }
        out.push_str(END);
        rest = &rest[end + END.len()..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checked(tcp: serde_json::Value) -> Result<(), DynamoDbError> {
        let tcp = serde_json::from_value(tcp).expect("parameters");
        validate_table_creation_parameters(
            &super::super::create_table_input_from_params(&tcp),
            &LimitsConfig::default(),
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
        let mut three_keys = on_demand("ok-table", serde_json::json!(null));
        three_keys["AttributeDefinitions"] = serde_json::json!([
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": "b", "AttributeType": "S" },
            { "AttributeName": "x' at 'y", "AttributeType": "S" }
        ]);
        three_keys["KeySchema"] = serde_json::json!([
            { "AttributeName": "pk", "KeyType": "HASH" },
            { "AttributeName": "b", "KeyType": "RANGE" },
            { "AttributeName": "x' at 'y", "KeyType": "RANGE" }
        ]);
        let m = refusal(three_keys);
        assert!(m.contains("attributeName=x' at 'y,"), "{m}");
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
