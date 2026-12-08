// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check that a key schema names each attribute once.

use std::collections::HashSet;

use crate::error::DynamoDbError;
use crate::types::KeySchemaElement;

/// The sentence the service answers when one attribute is named in two
/// elements of a key schema. It carries no `One or more parameter values
/// were invalid:` prefix.
pub const DUPLICATE_KEY_ATTRIBUTE: &str =
    "The KeySchema contains multiple key attributes with the same name";

/// The sentence the service answers when a key schema that names one
/// attribute twice has more elements than the request has attribute
/// definitions. Measured by a reviewer on 2026-12-08 for a table key schema,
/// a GSI key schema and an `UpdateTable` index `Create`.
pub const TOO_FEW_DEFINITIONS: &str =
    "Invalid KeySchema: Some index key attribute have no definition";

/// Whether a key schema names one attribute in two elements.
///
/// A schema of exactly two elements with different key types, in either
/// order, on the same name is left to the separate rule for that case, which
/// has its own sentence. The service answers that sentence for
/// `[a HASH, a RANGE]` and for `[a RANGE, a HASH]`. The scan is linear in the
/// number of elements: an `UpdateTable` index `Create` reaches it before
/// anything bounds the key schema.
#[must_use]
pub fn repeats_a_key_attribute(key_schema: &[KeySchemaElement]) -> bool {
    if let [first, second] = key_schema
        && first.key_type != second.key_type
    {
        return false;
    }
    let mut seen = HashSet::with_capacity(key_schema.len());
    key_schema
        .iter()
        .any(|element| !seen.insert(element.attribute_name.as_str()))
}

/// Refuse a key schema that names one attribute in two elements.
///
/// See [`repeats_a_key_attribute`] for the schemas it leaves alone.
///
/// # Errors
///
/// `ValidationException` with [`DUPLICATE_KEY_ATTRIBUTE`].
pub fn validate_distinct_key_attributes(
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    if repeats_a_key_attribute(key_schema) {
        return Err(DynamoDbError::ValidationException(
            DUPLICATE_KEY_ATTRIBUTE.to_owned(),
        ));
    }
    Ok(())
}

/// [`validate_distinct_key_attributes`] for a table, a GSI or an `UpdateTable`
/// index `Create`: a schema that repeats a name and has more elements than
/// the request has attribute definitions is answered with
/// [`TOO_FEW_DEFINITIONS`] first.
///
/// # Errors
///
/// `ValidationException` with [`TOO_FEW_DEFINITIONS`] or
/// [`DUPLICATE_KEY_ATTRIBUTE`].
pub fn validate_distinct_key_attributes_defined(
    key_schema: &[KeySchemaElement],
    definition_count: usize,
) -> Result<(), DynamoDbError> {
    if repeats_a_key_attribute(key_schema) && key_schema.len() > definition_count {
        return Err(DynamoDbError::ValidationException(
            TOO_FEW_DEFINITIONS.to_owned(),
        ));
    }
    validate_distinct_key_attributes(key_schema)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::KeyType;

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
    fn a_three_element_schema_is_refused() {
        use KeyType::{Hash, Range};
        assert!(refused(&[("a", Hash), ("b", Range), ("a", Range)]));
    }

    #[test]
    fn distinct_names_and_a_two_element_pair_of_different_key_types_pass() {
        use KeyType::{Hash, Range};
        assert!(validate_distinct_key_attributes(&schema(&[("a", Hash), ("b", Range)])).is_ok());
        assert!(validate_distinct_key_attributes(&schema(&[("a", Hash)])).is_ok());
        assert!(validate_distinct_key_attributes(&schema(&[("a", Hash), ("a", Range)])).is_ok());
        assert!(validate_distinct_key_attributes(&schema(&[("a", Range), ("a", Hash)])).is_ok());
        assert!(validate_distinct_key_attributes(&[]).is_ok());
    }

    /// An `UpdateTable` index `Create` reaches the scan before anything
    /// bounds its key schema. A reviewer measured 29.7 s for 100,000
    /// elements with a scan of every pair. This test does not read the
    /// clock, so it cannot fail on a slow machine. It checks the answer for
    /// an input of 200,000 elements: a pairwise scan gives the same answer
    /// but takes minutes, which a run of the suite would show.
    #[test]
    fn a_large_key_schema_gets_the_right_answer() {
        use KeyType::Hash;
        let mut elements: Vec<(String, KeyType)> =
            (0..200_000).map(|i| (format!("a{i}"), Hash)).collect();
        let pairs: Vec<(&str, KeyType)> = elements.iter().map(|(n, t)| (n.as_str(), *t)).collect();
        assert!(validate_distinct_key_attributes(&schema(&pairs)).is_ok());
        elements.push(("a0".to_owned(), Hash));
        let pairs: Vec<(&str, KeyType)> = elements.iter().map(|(n, t)| (n.as_str(), *t)).collect();
        assert!(refused(&pairs));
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
            // An unused definition beside `pk`: with only `pk` defined the
            // service answers the count sentence (see the count test).
            let input = table(
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                Value::Null,
                &["pk", "x"],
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
        // that were already there. A reviewer measured the length order on
        // the service on 2026-12-05. #595 reports the service answering an
        // index name fault before the billing rules (measured 2026-11-25),
        // and the billing rules come before the new rule (see the test for
        // the billing order).

        #[test]
        fn the_table_length_rule_runs_before_the_new_rule() {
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
        }

        #[test]
        fn a_gsi_index_name_fault_runs_before_the_new_rule() {
            let mut named = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "HASH"), key("g", "HASH")]),
                &["pk", "g"],
            );
            named.global_secondary_indexes.as_mut().unwrap()[0].index_name = "a".to_owned();
            assert!(answer(&named).contains("indexName"), "{}", answer(&named));
        }

        // Measured in us-east-1 on 2026-12-05 (2 of 2 each): a billing fault
        // answers before the repeated-name rule, before a key with no
        // definition and before an unused definition.
        #[test]
        fn a_billing_fault_is_answered_before_the_new_rule_and_the_definition_checks() {
            let throughput = || crate::types::ProvisionedThroughput {
                read_capacity_units: 1,
                write_capacity_units: 1,
            };
            let with_gsi_throughput = |gsi_keys: Value, definitions: &[&str]| {
                let mut input = table(json!([key("pk", "HASH")]), gsi_keys, definitions);
                input.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                    Some(throughput());
                input
            };
            let gsi_sentence = "ProvisionedThroughput should not be specified for index: \
                                gsi1509 when BillingMode is PAY_PER_REQUEST";
            // Valid keys.
            let valid = with_gsi_throughput(json!([key("g", "HASH")]), &["pk", "g"]);
            assert!(answer(&valid).contains(gsi_sentence), "{}", answer(&valid));
            // Beside a repeated name.
            let repeated =
                with_gsi_throughput(json!([key("g", "HASH"), key("g", "HASH")]), &["pk", "g"]);
            assert!(
                answer(&repeated).contains(gsi_sentence),
                "{}",
                answer(&repeated)
            );
            // Beside a key with no definition.
            let undefined = with_gsi_throughput(json!([key("g", "HASH")]), &["pk"]);
            assert!(
                answer(&undefined).contains(gsi_sentence),
                "{}",
                answer(&undefined)
            );
            // Beside an unused definition.
            let unused = with_gsi_throughput(json!([key("g", "HASH")]), &["pk", "g", "extra"]);
            assert!(
                answer(&unused).contains(gsi_sentence),
                "{}",
                answer(&unused)
            );
            // A table throughput on a PAY_PER_REQUEST table: valid keys, a
            // key with no definition, an unused definition.
            let table_sentence = "Neither ReadCapacityUnits";
            for definitions in [&["pk", "sk"][..], &["pk"], &["pk", "sk", "extra"]] {
                let mut input = table(hash_range(["pk", "sk"]), Value::Null, definitions);
                input.provisioned_throughput = Some(throughput());
                assert!(
                    answer(&input).contains(table_sentence),
                    "{definitions:?}: {}",
                    answer(&input)
                );
            }
        }

        // Rows measured by a reviewer against the service on 2026-12-08
        // (2 of 2 each). Table `[pk HASH]`, GSI `[g HASH, g HASH]`.
        const UNDEFINED_PK: &str = "Some index key attributes are not defined in \
                                    AttributeDefinitions. Keys: [pk], AttributeDefinitions: [";

        #[test]
        fn a_table_key_with_no_definition_is_answered_before_the_gsi_rule() {
            for definitions in [&["g"][..], &["g", "x"], &["g", "x", "y"]] {
                let input = table(
                    json!([key("pk", "HASH")]),
                    json!([key("g", "HASH"), key("g", "HASH")]),
                    definitions,
                );
                let message = answer(&input);
                assert!(message.contains(UNDEFINED_PK), "{definitions:?}: {message}");
                assert!(
                    message.ends_with(&format!("[{}]", definitions.join(", "))),
                    "{message}"
                );
            }
        }

        #[test]
        fn an_undefined_table_sort_key_is_answered_before_the_gsi_rule() {
            let input = table(
                hash_range(["pk", "sk"]),
                json!([key("g", "HASH"), key("g", "HASH")]),
                &["pk", "g"],
            );
            let message = answer(&input);
            assert!(
                message.contains("Keys: [sk], AttributeDefinitions: [pk, g]"),
                "{message}"
            );
        }

        fn defs(names: &[&str]) -> Value {
            Value::Array(
                names
                    .iter()
                    .map(|n| json!({ "AttributeName": n, "AttributeType": "S" }))
                    .collect(),
            )
        }

        fn index_json(name: &str, keys: Value) -> Value {
            json!({
                "IndexName": name,
                "KeySchema": keys,
                "Projection": { "ProjectionType": "KEYS_ONLY" },
            })
        }

        /// Table `[pk HASH, sk RANGE]` with the given GSIs and LSIs.
        fn with_indexes(
            definitions: &[&str],
            gsis: &[(&str, Value)],
            lsis: &[(&str, Value)],
        ) -> CreateTableInput {
            let mut body = json!({
                "TableName": "t1509",
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": defs(definitions),
                "KeySchema": [key("pk", "HASH"), key("sk", "RANGE")],
            });
            if !gsis.is_empty() {
                body["GlobalSecondaryIndexes"] =
                    gsis.iter().map(|(n, k)| index_json(n, k.clone())).collect();
            }
            if !lsis.is_empty() {
                body["LocalSecondaryIndexes"] =
                    lsis.iter().map(|(n, k)| index_json(n, k.clone())).collect();
            }
            serde_json::from_value(body).unwrap()
        }

        #[test]
        fn another_gsis_undefined_key_is_answered_after_the_rule() {
            // Table keys defined; the key `h` of the second index is not.
            let input = with_indexes(
                &["pk", "sk", "g"],
                &[
                    ("gsi1", json!([key("g", "HASH"), key("g", "HASH")])),
                    ("gsi2", json!([key("h", "HASH")])),
                ],
                &[],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        #[test]
        fn an_lsi_repeating_a_name_gets_the_sentence_before_its_shape_checks() {
            // Table `[pk HASH, sk RANGE]`; LSI `[pk HASH, pk HASH]` and
            // `[s HASH, s HASH]` (the HASH-match check would answer first).
            for keys in [
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                json!([key("s", "HASH"), key("s", "HASH")]),
            ] {
                let input = with_indexes(&["pk", "sk", "s"], &[], &[("lsi1", keys.clone())]);
                assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE, "{keys}");
            }
        }

        // The LSI rule runs beside the LSI shape checks, as on main, and the
        // billing checks run after it. Nobody has measured the service for
        // either order. These tests pin what the code does so a change to the
        // order is a visible choice. The same LSI `[pk, pk]` answers the LSI
        // shape sentence on main.
        #[test]
        fn an_lsi_repeating_a_name_is_answered_before_a_gsi_billing_fault() {
            let mut input = with_indexes(
                &["pk", "sk", "g"],
                &[("gsi1", json!([key("g", "HASH")]))],
                &[("lsi1", json!([key("pk", "HASH"), key("pk", "HASH")]))],
            );
            input.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                Some(crate::types::ProvisionedThroughput {
                    read_capacity_units: 1,
                    write_capacity_units: 1,
                });
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        #[test]
        fn an_lsi_repeating_a_name_is_answered_before_the_table_key_definitions_check() {
            // `sk` is a table key with no definition.
            let input = with_indexes(
                &["pk", "x"],
                &[],
                &[("lsi1", json!([key("pk", "HASH"), key("pk", "HASH")]))],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        #[test]
        fn a_gsi_repeating_a_name_gets_the_sentence_before_its_shape_checks() {
            let rows = [
                json!([key("g", "RANGE"), key("g", "RANGE")]),
                json!([key("a", "RANGE"), key("b", "HASH"), key("a", "HASH")]),
                json!([key("a", "HASH"), key("b", "RANGE"), key("a", "HASH")]),
                json!([
                    key("a", "HASH"),
                    key("b", "HASH"),
                    key("c", "HASH"),
                    key("d", "HASH"),
                    key("a", "HASH")
                ]),
            ];
            for keys in rows {
                let input = with_indexes(
                    &["pk", "sk", "a", "b", "c", "d", "g"],
                    &[("gsi1", keys.clone())],
                    &[],
                );
                assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE, "{keys}");
            }
        }

        #[test]
        fn the_order_runs_index_by_index() {
            let names = ["pk", "sk", "g", "h"];
            let repeated = json!([key("g", "HASH"), key("g", "HASH")]);
            let shape = json!([key("h", "RANGE")]);
            // The repeated name first: the sentence.
            let input = with_indexes(
                &names,
                &[("gsi1", repeated.clone()), ("gsi2", shape.clone())],
                &[],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
            // The shape fault first: its own sentence.
            let input = with_indexes(&names, &[("gsi1", shape), ("gsi2", repeated)], &[]);
            assert!(
                answer(&input).contains("first KeySchemaElement is not a HASH type"),
                "{}",
                answer(&input)
            );
        }

        #[test]
        fn a_schema_with_more_elements_than_definitions_gets_the_count_sentence() {
            // Table `[pk, pk]` with no definitions and with only `pk`, and
            // GSI `[g, g]` with only `pk` defined.
            let none = table(
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                Value::Null,
                &[],
            );
            assert_eq!(answer(&none), TOO_FEW_DEFINITIONS);
            let one = table(
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                Value::Null,
                &["pk"],
            );
            assert_eq!(answer(&one), TOO_FEW_DEFINITIONS);
            let gsi = table(
                json!([key("pk", "HASH")]),
                json!([key("g", "HASH"), key("g", "HASH")]),
                &["pk"],
            );
            assert_eq!(answer(&gsi), TOO_FEW_DEFINITIONS);
        }

        #[test]
        fn the_multipart_table_branch_refuses_a_repeated_name() {
            let input = table(
                json!([key("pk", "HASH"), key("pk", "HASH")]),
                Value::Null,
                &["pk", "x"],
            );
            let limits = LimitsConfig {
                allow_multipart_table_keys: true,
                ..LimitsConfig::default()
            };
            assert!(matches!(
                validate_create_table(&input, &limits),
                Err(DynamoDbError::ValidationException(m)) if m == DUPLICATE_KEY_ATTRIBUTE
            ));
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
