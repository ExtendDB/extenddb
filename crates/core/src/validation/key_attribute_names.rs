// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check that a key schema names each attribute once.

use crate::error::DynamoDbError;
use crate::types::{KeySchemaElement, KeyType};

/// The sentence the service answers when one attribute is named in two
/// elements of a key schema. It carries no `One or more parameter values
/// were invalid:` prefix.
pub const DUPLICATE_KEY_ATTRIBUTE: &str =
    "The KeySchema contains multiple key attributes with the same name";

/// Refuse a key schema that names one attribute in two elements.
///
/// A schema of exactly one HASH and one RANGE element on the same name is
/// left to the separate rule for that case, which has its own sentence.
///
/// # Errors
///
/// `ValidationException` with [`DUPLICATE_KEY_ATTRIBUTE`].
pub fn validate_distinct_key_attributes(
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    if let [hash, range] = key_schema
        && hash.key_type == KeyType::Hash
        && range.key_type == KeyType::Range
    {
        return Ok(());
    }
    for (position, element) in key_schema.iter().enumerate() {
        if key_schema[position + 1..]
            .iter()
            .any(|later| later.attribute_name == element.attribute_name)
        {
            return Err(DynamoDbError::ValidationException(
                DUPLICATE_KEY_ATTRIBUTE.to_owned(),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(elements: &[(&str, KeyType)]) -> Vec<KeySchemaElement> {
        elements
            .iter()
            .map(|(name, key_type)| KeySchemaElement {
                attribute_name: (*name).to_owned(),
                key_type: *key_type,
            })
            .collect()
    }

    fn refused(elements: &[(&str, KeyType)]) -> bool {
        match validate_distinct_key_attributes(&schema(elements)) {
            Err(DynamoDbError::ValidationException(m)) => m == DUPLICATE_KEY_ATTRIBUTE,
            _ => false,
        }
    }

    #[test]
    fn a_name_in_two_elements_is_refused() {
        use KeyType::{Hash, Range};
        assert!(refused(&[("g", Hash), ("g", Hash)]));
        assert!(refused(&[("a", Hash), ("b", Hash), ("a", Range)]));
        assert!(refused(&[
            ("a", Hash),
            ("b", Hash),
            ("b", Hash),
            ("c", Range)
        ]));
    }

    #[test]
    fn a_reversed_hash_range_pair_and_a_three_element_schema_are_refused() {
        use KeyType::{Hash, Range};
        assert!(refused(&[("a", Range), ("a", Hash)]));
        assert!(refused(&[("a", Hash), ("b", Range), ("a", Range)]));
    }

    #[test]
    fn distinct_names_and_the_hash_range_pair_pass() {
        use KeyType::{Hash, Range};
        assert!(validate_distinct_key_attributes(&schema(&[("a", Hash), ("b", Range)])).is_ok());
        assert!(validate_distinct_key_attributes(&schema(&[("a", Hash)])).is_ok());
        assert!(validate_distinct_key_attributes(&schema(&[("a", Hash), ("a", Range)])).is_ok());
        assert!(validate_distinct_key_attributes(&[]).is_ok());
    }

    // Rows of the table in #1509, measured in us-east-1 on 2026-11-25.
    mod create_table {
        use super::super::*;
        use crate::limits::LimitsConfig;
        use crate::types::CreateTableInput;
        use crate::validation::{validate_create_table, validate_recorded_table};
        use serde_json::{Value, json};

        fn key(name: &str, key_type: &str) -> Value {
            json!({ "AttributeName": name, "KeyType": key_type })
        }

        fn table(table_keys: Value, gsi_keys: Value, definitions: &[&str]) -> CreateTableInput {
            let defined: Vec<Value> = definitions
                .iter()
                .map(|n| json!({ "AttributeName": n, "AttributeType": "S" }))
                .collect();
            let mut body = json!({
                "TableName": "t1509",
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": defined,
                "KeySchema": table_keys,
            });
            if !gsi_keys.is_null() {
                body["GlobalSecondaryIndexes"] = json!([{
                    "IndexName": "gsi1509",
                    "KeySchema": gsi_keys,
                    "Projection": { "ProjectionType": "KEYS_ONLY" },
                }]);
            }
            serde_json::from_value(body).unwrap()
        }

        fn answer(input: &CreateTableInput) -> String {
            match validate_create_table(input, &LimitsConfig::default()) {
                Err(DynamoDbError::ValidationException(m)) => m,
                other => panic!("{other:?}"),
            }
        }

        #[test]
        fn a_table_key_schema_naming_pk_twice_gets_the_sentence() {
            let input = table(
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                Value::Null,
                &["pk"],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        #[test]
        fn a_gsi_key_schema_naming_one_attribute_twice_gets_the_sentence() {
            let pk = || json!([key("pk", "HASH")]);
            let rows = [
                json!([key("g", "HASH"), key("g", "HASH")]),
                json!([
                    key("a", "HASH"),
                    key("b", "HASH"),
                    key("b", "HASH"),
                    key("c", "RANGE")
                ]),
                json!([key("a", "HASH"), key("b", "HASH"), key("a", "RANGE")]),
            ];
            for gsi in rows {
                let input = table(pk(), gsi.clone(), &["pk", "g", "a", "b", "c"]);
                assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE, "{gsi}");
            }
        }

        #[test]
        fn the_sentence_comes_before_the_key_definition_and_shape_checks() {
            // A GSI key `g` with no definition, and a table key schema whose
            // second element is not RANGE.
            let input = table(
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                json!([key("g", "HASH"), key("g", "HASH")]),
                &["x", "y"],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        fn hash_range(names: [&str; 2]) -> Value {
            json!([key(names[0], "HASH"), key(names[1], "RANGE")])
        }

        // The checks below pin where the new rule runs among the checks
        // that were already there. The issue measures only that the rule
        // comes before the key definition sentence and the second-element
        // sentence; every other order here is the order of main, and none
        // of it is measured against the service.

        #[test]
        fn the_table_length_rule_and_the_first_element_rule_run_before_the_new_rule() {
            let three = table(
                json!([key("pk", "HASH"), key("pk", "HASH"), key("pk", "RANGE")]),
                Value::Null,
                &["pk"],
            );
            assert!(
                answer(&three).contains("length less than or equal to 2"),
                "{}",
                answer(&three)
            );
            let reversed = table(
                json!([key("a", "RANGE"), key("a", "HASH")]),
                Value::Null,
                &["a"],
            );
            assert_eq!(
                answer(&reversed),
                "First KeySchemaElement is not a HASH type"
            );
        }

        #[test]
        fn a_gsi_index_name_fault_and_a_gsi_shape_fault_run_before_the_new_rule() {
            let mut named = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "HASH"), key("g", "HASH")]),
                &["pk", "g"],
            );
            named.global_secondary_indexes.as_mut().unwrap()[0].index_name = "a".to_owned();
            assert!(answer(&named).contains("indexName"), "{}", answer(&named));
            let shape = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "RANGE"), key("g", "HASH")]),
                &["pk", "g"],
            );
            assert!(
                answer(&shape).contains("first KeySchemaElement is not a HASH type"),
                "{}",
                answer(&shape)
            );
        }

        #[test]
        fn the_billing_checks_keep_their_place_after_the_key_schema_checks() {
            let throughput = || crate::types::ProvisionedThroughput {
                read_capacity_units: 1,
                write_capacity_units: 1,
            };
            // A GSI throughput on a PAY_PER_REQUEST table, valid keys: the
            // billing sentence, as on main.
            let mut billing = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "HASH")]),
                &["pk", "g"],
            );
            billing.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                Some(throughput());
            assert!(
                answer(&billing).contains("ProvisionedThroughput should not be specified"),
                "a GSI throughput on PAY_PER_REQUEST did not get the billing sentence"
            );
            // The same fault beside a shape fault: the shape sentence first.
            let mut shape = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "RANGE")]),
                &["pk", "g"],
            );
            shape.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                Some(throughput());
            assert!(
                answer(&shape).contains("first KeySchemaElement is not a HASH type"),
                "{}",
                answer(&shape)
            );
            // Beside a repeated name the new rule answers first, because it
            // runs before the definition checks that precede billing.
            let mut repeated = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "HASH"), key("g", "HASH")]),
                &["pk", "g"],
            );
            repeated.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                Some(throughput());
            assert_eq!(answer(&repeated), DUPLICATE_KEY_ATTRIBUTE);
            // A table throughput on a PAY_PER_REQUEST table, valid keys.
            let mut table_billing = table(hash_range(["pk", "sk"]), Value::Null, &["pk", "sk"]);
            table_billing.provisioned_throughput = Some(throughput());
            assert!(
                answer(&table_billing).contains("Neither ReadCapacityUnits"),
                "a table throughput on PAY_PER_REQUEST did not get the billing sentence"
            );
        }

        #[test]
        fn a_recorded_table_with_a_repeated_gsi_key_attribute_still_passes() {
            let input = table(
                json!([key("pk", "HASH")]),
                json!([key("a", "HASH"), key("b", "HASH"), key("a", "RANGE")]),
                &["pk", "a", "b"],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
            assert!(validate_recorded_table(&input, &LimitsConfig::default()).is_ok());
        }
    }
}
