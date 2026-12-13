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

/// The sentence the service answers when a key schema has more elements than
/// the request has attribute definitions (rule 1 of `key_definitions.rs`),
/// also when the schema names one attribute twice. Measured by a reviewer on
/// 2026-12-08 for such a table key schema, GSI key schema and `UpdateTable`
/// index `Create`.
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

    // Rows of the table in #1509 (measured in us-east-1 on 2026-11-25) and
    // the rows a reviewer measured on 2026-12-05 and 2026-12-08, 2 of 2 each.
    // One table of rows, read by one loop.
    mod create_table {
        use super::super::*;
        use crate::limits::LimitsConfig;
        use crate::types::{BillingMode, CreateTableInput, ProvisionedThroughput};
        use crate::validation::{validate_create_table, validate_recorded_table};
        use serde_json::{Value, json};

        fn key(name: &str, key_type: &str) -> Value {
            json!({ "AttributeName": name, "KeyType": key_type })
        }

        fn hash_hash(name: &str) -> Value {
            json!([key(name, "HASH"), key(name, "HASH")])
        }

        fn hash_range(names: [&str; 2]) -> Value {
            json!([key(names[0], "HASH"), key(names[1], "RANGE")])
        }

        /// The one builder: the table's keys, its GSIs and LSIs as (name,
        /// key schema) pairs, and its definitions. The billing mode is
        /// PAY_PER_REQUEST.
        fn table(
            table_keys: Value,
            gsis: &[(&str, Value)],
            lsis: &[(&str, Value)],
            definitions: &[&str],
        ) -> CreateTableInput {
            let index = |name: &str, keys: &Value| {
                json!({
                    "IndexName": name,
                    "KeySchema": keys,
                    "Projection": { "ProjectionType": "KEYS_ONLY" },
                })
            };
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
            if !gsis.is_empty() {
                body["GlobalSecondaryIndexes"] = gsis.iter().map(|(n, k)| index(n, k)).collect();
            }
            if !lsis.is_empty() {
                body["LocalSecondaryIndexes"] = lsis.iter().map(|(n, k)| index(n, k)).collect();
            }
            serde_json::from_value(body).unwrap()
        }

        fn answer(input: &CreateTableInput) -> String {
            match validate_create_table(input, &LimitsConfig::default()) {
                Err(DynamoDbError::ValidationException(m)) => m,
                other => panic!("{other:?}"),
            }
        }

        /// The `Keys:` answer for a table key with no definition: the table's
        /// keys and the definitions, each in the order of `key_definitions.rs`.
        fn undefined(keys: &str, definitions: &str) -> String {
            format!(
                "One or more parameter values were invalid: Some index key attributes are \
                 not defined in AttributeDefinitions. Keys: [{keys}], \
                 AttributeDefinitions: [{definitions}]"
            )
        }

        enum Expect {
            Exact(String),
            Contains(&'static str),
        }

        struct Row {
            label: &'static str,
            table_keys: Value,
            gsis: Vec<(&'static str, Value)>,
            lsis: Vec<(&'static str, Value)>,
            definitions: Vec<&'static str>,
            expect: Expect,
        }

        fn row(
            label: &'static str,
            table_keys: Value,
            gsis: Vec<(&'static str, Value)>,
            lsis: Vec<(&'static str, Value)>,
            definitions: Vec<&'static str>,
            expect: Expect,
        ) -> Row {
            Row {
                label,
                table_keys,
                gsis,
                lsis,
                definitions,
                expect,
            }
        }

        fn sentence() -> Expect {
            Expect::Exact(DUPLICATE_KEY_ATTRIBUTE.to_owned())
        }

        fn rows() -> Vec<Row> {
            let pk = || json!([key("pk", "HASH")]);
            let pk_sk = || hash_range(["pk", "sk"]);
            let gsi_g = || vec![("gsi1509", hash_hash("g"))];
            vec![
                // The table key schema. An unused definition beside `pk`:
                // with only `pk` defined the service answers the count
                // sentence (see the count rows).
                row(
                    "table_pk_twice",
                    hash_hash("pk"),
                    vec![],
                    vec![],
                    vec!["pk", "x"],
                    sentence(),
                ),
                // Beside `pk` defined twice the table's rule still answers
                // first, where a GSI's answers after the duplicate rule
                // (measured 2026-12-13).
                row(
                    "table_pk_twice_definitions_pk_twice",
                    hash_hash("pk"),
                    vec![],
                    vec![],
                    vec!["pk", "pk"],
                    sentence(),
                ),
                // GSI key schemas.
                row(
                    "gsi_g_twice",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["pk", "g"],
                    sentence(),
                ),
                // Definitions that name `pk` twice: the service answers
                // `Attribute Name is duplicated: pk` here (a reviewer
                // measured it), the duplicate rule of `key_definitions.rs`.
                row(
                    "definitions_pk_twice_gsi_g_twice",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["pk", "pk"],
                    Expect::Exact("Attribute Name is duplicated: pk".to_owned()),
                ),
                row(
                    "gsi_hash_twice_then_range",
                    pk(),
                    vec![(
                        "gsi1509",
                        json!([
                            key("a", "HASH"),
                            key("b", "HASH"),
                            key("b", "HASH"),
                            key("c", "RANGE")
                        ]),
                    )],
                    vec![],
                    vec!["pk", "a", "b", "c"],
                    sentence(),
                ),
                row(
                    "gsi_hash_and_range_on_one_of_three",
                    pk(),
                    vec![(
                        "gsi1509",
                        json!([key("a", "HASH"), key("b", "HASH"), key("a", "RANGE")]),
                    )],
                    vec![],
                    vec!["pk", "a", "b"],
                    sentence(),
                ),
                // The rule comes before the key definition and shape checks:
                // a GSI key `g` with no definition, and a table key schema
                // whose second element is not RANGE.
                row(
                    "rule_before_definitions",
                    hash_hash("pk"),
                    gsi_g(),
                    vec![],
                    vec!["x", "y"],
                    sentence(),
                ),
                // A GSI key `g` named twice and not defined answers the rule
                // before the listing of `key_definitions.rs` (measured
                // 2026-12-13).
                row(
                    "gsi_g_twice_undefined",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["pk", "x", "y"],
                    sentence(),
                ),
                row(
                    "gsi_g_twice_then_range_undefined",
                    pk(),
                    vec![(
                        "gsi1509",
                        json!([key("g", "HASH"), key("g", "HASH"), key("g", "RANGE")]),
                    )],
                    vec![],
                    vec!["pk", "x", "y", "z"],
                    sentence(),
                ),
                // A GSI that repeats a name answers before its shape checks.
                row(
                    "gsi_range_twice",
                    pk(),
                    vec![("gsi1509", json!([key("g", "RANGE"), key("g", "RANGE")]))],
                    vec![],
                    vec!["pk", "g"],
                    sentence(),
                ),
                row(
                    "gsi_range_hash_hash",
                    pk(),
                    vec![(
                        "gsi1509",
                        json!([key("a", "RANGE"), key("b", "HASH"), key("a", "HASH")]),
                    )],
                    vec![],
                    vec!["pk", "a", "b"],
                    sentence(),
                ),
                row(
                    "gsi_hash_range_hash",
                    pk(),
                    vec![(
                        "gsi1509",
                        json!([key("a", "HASH"), key("b", "RANGE"), key("a", "HASH")]),
                    )],
                    vec![],
                    vec!["pk", "a", "b"],
                    sentence(),
                ),
                row(
                    "gsi_five_hash_one_repeated",
                    pk(),
                    vec![(
                        "gsi1509",
                        json!([
                            key("a", "HASH"),
                            key("b", "HASH"),
                            key("c", "HASH"),
                            key("d", "HASH"),
                            key("a", "HASH")
                        ]),
                    )],
                    vec![],
                    vec!["pk", "a", "b", "c", "d"],
                    sentence(),
                ),
                // Where the rule runs among the checks that were already
                // there. The length rule and the index name check come first.
                row(
                    "table_length_rule_first",
                    json!([key("pk", "HASH"), key("pk", "HASH"), key("pk", "RANGE")]),
                    vec![],
                    vec![],
                    vec!["pk"],
                    Expect::Contains("length less than or equal to 2"),
                ),
                row(
                    "gsi_index_name_fault_first",
                    pk(),
                    vec![("a", hash_hash("g"))],
                    vec![],
                    vec!["pk", "g"],
                    Expect::Contains("indexName"),
                ),
                // The table's key definitions come before a GSI's rule; the
                // other indexes' definitions come after it.
                row(
                    "table_key_undefined_g",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["g"],
                    Expect::Exact(undefined("pk", "g")),
                ),
                row(
                    "table_key_undefined_g_x",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["g", "x"],
                    Expect::Exact(undefined("pk", "x, g")),
                ),
                row(
                    "table_key_undefined_g_x_y",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["g", "x", "y"],
                    Expect::Exact(undefined("pk", "x, y, g")),
                ),
                row(
                    "table_sort_key_undefined",
                    pk_sk(),
                    gsi_g(),
                    vec![],
                    vec!["pk", "g"],
                    Expect::Exact(undefined("sk, pk", "pk, g")),
                ),
                row(
                    "other_gsi_key_undefined",
                    pk_sk(),
                    vec![
                        ("gsi1", hash_hash("g")),
                        ("gsi2", json!([key("h", "HASH")])),
                    ],
                    vec![],
                    vec!["pk", "sk", "g"],
                    sentence(),
                ),
                // An LSI that repeats a name answers the rule before its
                // shape checks (the HASH-match check would answer first for
                // `s`), and after the table's key definitions.
                row(
                    "lsi_pk_twice",
                    pk_sk(),
                    vec![],
                    vec![("lsi1", hash_hash("pk"))],
                    vec!["pk", "sk", "s"],
                    sentence(),
                ),
                row(
                    "lsi_s_twice",
                    pk_sk(),
                    vec![],
                    vec![("lsi1", hash_hash("s"))],
                    vec!["pk", "sk", "s"],
                    sentence(),
                ),
                row(
                    "lsi_pk_twice_table_sort_key_undefined",
                    pk_sk(),
                    vec![],
                    vec![("lsi1", hash_hash("pk"))],
                    vec!["pk", "x"],
                    Expect::Exact(undefined("sk, pk", "x, pk")),
                ),
                // The order runs index by index.
                row(
                    "repeated_gsi_then_shape_fault_gsi",
                    pk(),
                    vec![
                        ("gsi1", hash_hash("g")),
                        ("gsi2", json!([key("h", "RANGE")])),
                    ],
                    vec![],
                    vec!["pk", "g", "h"],
                    sentence(),
                ),
                row(
                    "shape_fault_gsi_then_repeated_gsi",
                    pk(),
                    vec![
                        ("gsi1", json!([key("h", "RANGE")])),
                        ("gsi2", hash_hash("g")),
                    ],
                    vec![],
                    vec!["pk", "g", "h"],
                    Expect::Contains("first KeySchemaElement is not a HASH type"),
                ),
                // More key elements than definitions.
                row(
                    "count_table_no_definitions",
                    hash_hash("pk"),
                    vec![],
                    vec![],
                    vec![],
                    Expect::Exact(TOO_FEW_DEFINITIONS.to_owned()),
                ),
                row(
                    "count_table_only_pk",
                    hash_hash("pk"),
                    vec![],
                    vec![],
                    vec!["pk"],
                    Expect::Exact(TOO_FEW_DEFINITIONS.to_owned()),
                ),
                // The pair of different key types on one name: main's own
                // answer at `validate_key_schema`, now from the one constant.
                row(
                    "count_table_hash_and_range_on_pk",
                    hash_range(["pk", "pk"]),
                    vec![],
                    vec![],
                    vec!["pk"],
                    Expect::Exact(TOO_FEW_DEFINITIONS.to_owned()),
                ),
                row(
                    "count_gsi_only_pk",
                    pk(),
                    gsi_g(),
                    vec![],
                    vec!["pk"],
                    Expect::Exact(TOO_FEW_DEFINITIONS.to_owned()),
                ),
            ]
        }

        #[test]
        fn each_row_gets_the_answer_the_service_gives() {
            for r in rows() {
                let input = table(r.table_keys, &r.gsis, &r.lsis, &r.definitions);
                let message = answer(&input);
                match r.expect {
                    Expect::Exact(want) => assert_eq!(message, want, "{}", r.label),
                    Expect::Contains(want) => {
                        assert!(message.contains(want), "{}: {message}", r.label);
                    }
                }
            }
        }

        fn throughput() -> Option<ProvisionedThroughput> {
            Some(ProvisionedThroughput {
                read_capacity_units: 1,
                write_capacity_units: 1,
            })
        }

        // Measured in us-east-1 on 2026-12-05 (2 of 2 each): a billing fault
        // answers before the repeated-name rule, before a key with no
        // definition and before an unused definition.
        #[test]
        fn a_billing_fault_is_answered_before_the_new_rule_and_the_definition_checks() {
            let with_gsi_throughput = |gsi_keys: Value, definitions: &[&str]| {
                let mut input = table(
                    json!([key("pk", "HASH")]),
                    &[("gsi1509", gsi_keys)],
                    &[],
                    definitions,
                );
                input.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                    throughput();
                input
            };
            let gsi_sentence = "ProvisionedThroughput should not be specified for index: \
                                gsi1509 when BillingMode is PAY_PER_REQUEST";
            // Valid keys, a repeated name, a key with no definition, an
            // unused definition.
            let rows = [
                (json!([key("g", "HASH")]), vec!["pk", "g"]),
                (hash_hash("g"), vec!["pk", "g"]),
                (json!([key("g", "HASH")]), vec!["pk"]),
                (json!([key("g", "HASH")]), vec!["pk", "g", "extra"]),
            ];
            for (keys, definitions) in rows {
                let input = with_gsi_throughput(keys, &definitions);
                assert!(
                    answer(&input).contains(gsi_sentence),
                    "{definitions:?}: {}",
                    answer(&input)
                );
            }
            // A table throughput on a PAY_PER_REQUEST table: valid keys, a
            // key with no definition, an unused definition.
            for definitions in [&["pk", "sk"][..], &["pk"], &["pk", "sk", "extra"]] {
                let mut input = table(hash_range(["pk", "sk"]), &[], &[], definitions);
                input.provisioned_throughput = throughput();
                assert!(
                    answer(&input).contains("Neither ReadCapacityUnits"),
                    "{definitions:?}: {}",
                    answer(&input)
                );
            }
        }

        // Measured on 2026-12-08: an LSI that repeats a name beside a GSI
        // `ProvisionedThroughput` on a PAY_PER_REQUEST table gets the new
        // sentence. The GSI billing check does not run before an LSI's rule.
        #[test]
        fn an_lsi_repeating_a_name_is_answered_before_a_gsi_billing_fault() {
            let mut input = table(
                hash_range(["pk", "sk"]),
                &[("gsi1", json!([key("g", "HASH")]))],
                &[("lsi1", hash_hash("pk"))],
                &["pk", "sk", "g"],
            );
            input.global_secondary_indexes.as_mut().unwrap()[0].provisioned_throughput =
                throughput();
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        /// A PROVISIONED table with the given GSIs and LSIs; every GSI has
        /// no throughput except those named in `with_throughput`.
        fn provisioned(
            gsis: &[(&str, Value)],
            lsis: &[(&str, Value)],
            with_throughput: &[&str],
        ) -> CreateTableInput {
            let mut input = table(
                hash_range(["pk", "sk"]),
                gsis,
                lsis,
                &["pk", "sk", "g", "h"],
            );
            input.billing_mode = Some(BillingMode::Provisioned);
            input.provisioned_throughput = throughput();
            for gsi in input.global_secondary_indexes.iter_mut().flatten() {
                if with_throughput.contains(&gsi.index_name.as_str()) {
                    gsi.provisioned_throughput = throughput();
                }
            }
            input
        }

        // Measured in us-east-1 on 2026-12-09 (#1692, 2 of 2 each): a
        // provisioned GSI with no throughput answers before that same
        // index's own key faults, repeated name included. Not measured: a
        // repeat in a different index than the one without throughput.
        #[test]
        fn a_gsi_without_throughput_is_answered_before_its_own_repeated_name() {
            let input = provisioned(
                &[
                    ("gsi1", hash_hash("g")),
                    ("gsi2", json!([key("h", "HASH")])),
                ],
                &[],
                &["gsi2"],
            );
            assert_eq!(
                answer(&input),
                "One or more parameter values were invalid: ProvisionedThroughput is not \
                 specified for index: gsi1"
            );
        }

        // Not measured: with the repeat in an earlier GSI or in an LSI, and
        // the missing throughput on a later GSI, this change keeps its own
        // rule first. Pinned so a change of order is deliberate.
        #[test]
        fn a_repeat_in_another_index_is_answered_before_a_missing_gsi_throughput() {
            let earlier_gsi = provisioned(
                &[
                    ("gsi1", hash_hash("g")),
                    ("gsi2", json!([key("h", "HASH")])),
                ],
                &[],
                &["gsi1"],
            );
            assert_eq!(answer(&earlier_gsi), DUPLICATE_KEY_ATTRIBUTE);
            let lsi = provisioned(
                &[("gsi1", json!([key("g", "HASH")]))],
                &[("lsi1", hash_hash("pk"))],
                &[],
            );
            assert_eq!(answer(&lsi), DUPLICATE_KEY_ATTRIBUTE);
        }

        #[test]
        fn a_repeated_name_with_throughput_on_a_provisioned_table_is_refused() {
            let input = provisioned(&[("gsi1", hash_hash("g"))], &[], &["gsi1"]);
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
        }

        #[test]
        fn the_multipart_table_branch_refuses_a_repeated_name() {
            let input = table(hash_hash("pk"), &[], &[], &["pk", "x"]);
            let limits = LimitsConfig {
                allow_multipart_table_keys: true,
                ..LimitsConfig::default()
            };
            assert!(matches!(
                validate_create_table(&input, &limits),
                Err(DynamoDbError::ValidationException(m)) if m == DUPLICATE_KEY_ATTRIBUTE
            ));
            // The rule answers ahead of the multi-part shape checks, which
            // refuse a HASH after a RANGE.
            let keys = json!([key("a", "HASH"), key("b", "RANGE"), key("a", "HASH")]);
            let input = table(keys, &[], &[], &["a", "b", "x"]);
            assert!(matches!(
                validate_create_table(&input, &limits),
                Err(DynamoDbError::ValidationException(m)) if m == DUPLICATE_KEY_ATTRIBUTE
            ));
        }

        #[test]
        fn a_recorded_table_with_a_repeated_gsi_key_attribute_still_passes() {
            let input = table(
                json!([key("pk", "HASH")]),
                &[(
                    "gsi1509",
                    json!([key("a", "HASH"), key("b", "HASH"), key("a", "RANGE")]),
                )],
                &[],
                &["pk", "a", "b"],
            );
            assert_eq!(answer(&input), DUPLICATE_KEY_ATTRIBUTE);
            assert!(validate_recorded_table(&input, &LimitsConfig::default()).is_ok());
        }
    }
}
