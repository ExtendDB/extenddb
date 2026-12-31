// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A global secondary index (GSI) of a PROVISIONED `CreateTable` that carries
//! no `ProvisionedThroughput`.
//!
//! DynamoDB refuses it with `ValidationException` `One or more parameter
//! values were invalid: ProvisionedThroughput is not specified for index:
//! <name>`, naming the first such index in request order, whether
//! `BillingMode` is `PROVISIONED` or absent (measured in us-east-1 on
//! 2026-12-09, each request twice). A `WarmThroughput` or
//! `OnDemandThroughput` on the index does not stand in for it.
//!
//! Where it sits among the other `CreateTable` checks that ExtendDB makes
//! (same measurements, and the vector index and order rows of 2026-12-09):
//!
//! - After the checks `validate_create_table_constraints` makes (the table's
//!   own throughput, a throughput below 1, an index name), after a tag key
//!   prefixed `aws:`, after a name defined twice in `AttributeDefinitions`,
//!   and after the table's own key schema shape.
//! - After an empty key schema of any GSI, and after the member constraints of
//!   a vector index (a missing `Projection`, its name, `Dimensions` below 1,
//!   an empty vector attribute name). Its other rules (`Dimensions` above
//!   4096, the search schema, the count, the billing mode, conflicting
//!   dimensions, a defined vector attribute) come after.
//! - After an undefined key attribute of the table, which the service also
//!   reports before the local secondary index faults and the GSIs listed
//!   before this one.
//! - After the faults of the local secondary indexes, in this order: their
//!   key schema, their count, a table without a range key, an undefined key,
//!   and their projection. A key attribute named twice in an LSI answers
//!   before its key schema checks (measured on 2026-12-08, recorded in
//!   `tests/test_key_schema_repeated_attribute.py`). On 2026-12-10, beside a
//!   GSI without throughput, an LSI `[pk HASH, pk HASH]` got the repeated-name
//!   sentence (recorded in `tests/test_provisioned_gsi_throughput.py`). Its
//!   second element is not RANGE, so that LSI also breaks the LSI key schema
//!   rule: on 2026-12-16 (2 of 2 each), `[pk HASH, g HASH]` without the repeat
//!   got the sentence for a second element that is not RANGE, and with the
//!   repeat the request got the repeated-name sentence. So the repeat answers
//!   before the LSI key schema check as well as before the throughput
//!   sentence. Its place against the other faults in this list is not
//!   measured.
//! - After the faults of each GSI listed before it, index by index: its key
//!   schema shape, an undefined key, and its projection. A key attribute named
//!   twice in such a GSI answers before this sentence (measured on 2026-12-10,
//!   with a GSI whose key schema is two HASH elements of one name, a valid GSI
//!   key shape, recorded in `tests/test_provisioned_gsi_throughput.py`) and
//!   before its own shape checks (measured on 2026-12-08, recorded in
//!   `tests/test_key_schema_repeated_attribute.py`, and on 2026-12-13 beside a
//!   GSI without throughput, for `[g RANGE, g RANGE]` and
//!   `[a HASH, b RANGE, a HASH]`, 2 of 2 each); its place against the other
//!   faults in this list is not measured. With a first GSI `[g HASH, h HASH]`
//!   that has throughput, listed before the GSI without throughput, the
//!   request gets the throughput sentence for the GSI without throughput
//!   (measured on 2026-12-13, 2 of 2).
//! - Before the faults of the index it names: its key schema shape, a key
//!   attribute with no definition, a key attribute named twice, and its
//!   projection.
//! - Before an unused attribute definition, a repeated index name, the GSI
//!   count, the stream specification, and the account's throughput limits.
//!
//! The service also reports some faults first that ExtendDB does not check at
//! all, so ExtendDB answers this sentence for them: a table
//! `OnDemandThroughput` on a PROVISIONED table, a `ResourcePolicy` that is
//! not JSON, and more than 20 `NonKeyAttributes` on one index.
//!
//! A GSI of a `PAY_PER_REQUEST` `CreateTable` that carries a
//! `ProvisionedThroughput` gets `ProvisionedThroughput should not be
//! specified for index: <name> when BillingMode is PAY_PER_REQUEST` at the
//! same place (measured in us-east-1 on 2026-12-28, each request twice):
//! after an undefined table key, the faults of the local secondary indexes
//! (their key schema, a repeated key name, a table without a range key, an
//! undefined key, their projection), and the shape, an undefined key, a
//! repeated key name and the projection of each GSI listed before it. It
//! answers before the shape, an undefined key and a repeated key name of the
//! index it names, before that index's projection, and before the stream
//! specification. A GSI listed after it with a shape fault does not answer
//! first. A repeated key name of an LSI or of an earlier GSI answers first
//! when the two elements have one key type. A HASH and a RANGE of one name
//! answer "Both the Hash Key and the Range Key element in the KeySchema have
//! the same name" first on DynamoDB, and ExtendDB answers the PAY_PER_REQUEST
//! sentence instead (#1073, #1596).
//! Two local secondary indexes of one name answer "Duplicate index name"
//! first on DynamoDB (measured 2026-12-28, 2 of 2), and ExtendDB does not
//! (#2976). An empty key schema of a GSI is a member constraint on DynamoDB
//! that ExtendDB lacks (#1109, #2814). With one on the request, the key schema checks
//! run as before this rule and check the throughput of their own index only.
//! The place against the vector index member constraints is not measured. An empty
//! `NonKeyAttributes`, more than 20 of them, and a throughput below 1 on an
//! earlier GSI are member constraints on DynamoDB (#2916, #2953, #1109).

use super::vector_members::validate_vector_index_member_constraints;
use super::{
    check_projection, validate_gsi_billing, validate_gsi_key_schema_list,
    validate_index_key_definitions, validate_local_index_faults,
};
use crate::error::DynamoDbError;
use crate::limits::LimitsConfig;
use crate::types::{BillingMode, CreateTableInput};

/// Refuse a PROVISIONED `CreateTable` whose GSI has no
/// `ProvisionedThroughput`, or a `PAY_PER_REQUEST` one whose GSI has one,
/// after the checks the service makes first (see the module documentation).
/// Any other request passes unchanged.
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub(super) fn validate_gsi_throughput_specified(
    input: &CreateTableInput,
    limits: &LimitsConfig,
    refuse_repeated_key_attribute: bool,
) -> Result<(), DynamoDbError> {
    let on_demand = input.billing_mode == Some(BillingMode::PayPerRequest);
    let gsis = input
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default();
    let Some(position) = gsis
        .iter()
        .position(|g| g.provisioned_throughput.is_some() == on_demand)
    else {
        return Ok(());
    };
    // An empty GSI key schema is a member constraint the service reports
    // before this rule; `validate_gsi_key_schemas` answers it, as before.
    if gsis.iter().any(|g| g.key_schema.is_empty()) {
        return Ok(());
    }

    validate_vector_index_member_constraints(input)?;

    validate_local_index_faults(input, limits, refuse_repeated_key_attribute)?;

    // Each GSI listed before it, in turn: its key schema shape, its key
    // definitions, its projection.
    let recorded = !refuse_repeated_key_attribute;
    for gsi in &gsis[..position] {
        validate_gsi_key_schema_list(
            input,
            limits,
            std::slice::from_ref(gsi),
            refuse_repeated_key_attribute,
        )?;
        validate_index_key_definitions(&gsi.key_schema, &input.attribute_definitions, recorded)?;
        check_projection(&gsi.projection)?;
    }

    if on_demand {
        return validate_gsi_billing(&gsis[position], BillingMode::PayPerRequest);
    }
    Err(DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: ProvisionedThroughput is not specified \
         for index: {}",
        gsis[position].index_name
    )))
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::error::DynamoDbError;
    use crate::limits::LimitsConfig;
    use crate::validation::{DUPLICATE_KEY_ATTRIBUTE, validate_create_table};

    const MISSING: &str = "One or more parameter values were invalid: ProvisionedThroughput is not specified for index: ";

    fn gsi(name: &str, keys: Value, throughput: bool) -> Value {
        let mut index = json!({
            "IndexName": name,
            "KeySchema": keys,
            "Projection": { "ProjectionType": "KEYS_ONLY" },
        });
        if throughput {
            index["ProvisionedThroughput"] =
                json!({ "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 });
        }
        index
    }

    fn hash(name: &str) -> Value {
        json!([{ "AttributeName": name, "KeyType": "HASH" }])
    }

    fn table(gsis: Value) -> Value {
        json!({
            "TableName": "t1692",
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
            "AttributeDefinitions": [
                { "AttributeName": "pk", "AttributeType": "S" },
                { "AttributeName": "g", "AttributeType": "S" },
                { "AttributeName": "h", "AttributeType": "S" },
            ],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 },
            "GlobalSecondaryIndexes": gsis,
        })
    }

    fn message(body: Value) -> String {
        match validate_create_table(
            &serde_json::from_value(body).unwrap(),
            &LimitsConfig::default(),
        ) {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_first_gsi_without_throughput_is_named() {
        let both = table(json!([
            gsi("gsi1", hash("g"), false),
            gsi("gsi2", hash("h"), false)
        ]));
        assert_eq!(message(both), format!("{MISSING}gsi1"));
        let second = table(json!([
            gsi("gsi1", hash("g"), true),
            gsi("gsi2", hash("h"), false)
        ]));
        assert_eq!(message(second), format!("{MISSING}gsi2"));
    }

    #[test]
    fn billing_mode_absent_is_provisioned() {
        let mut body = table(json!([
            gsi("gsi1", hash("g"), false),
            gsi("gsi2", hash("h"), true)
        ]));
        body.as_object_mut().unwrap().remove("BillingMode");
        assert_eq!(message(body), format!("{MISSING}gsi1"));
    }

    #[test]
    fn an_on_demand_gsi_without_throughput_is_accepted() {
        let mut body = table(json!([
            gsi("gsi1", hash("g"), false),
            gsi("gsi2", hash("h"), false)
        ]));
        body["BillingMode"] = json!("PAY_PER_REQUEST");
        body.as_object_mut()
            .unwrap()
            .remove("ProvisionedThroughput");
        validate_create_table(
            &serde_json::from_value(body).unwrap(),
            &LimitsConfig::default(),
        )
        .unwrap();
    }

    fn repeated(name: &str) -> Value {
        json!([
            { "AttributeName": name, "KeyType": "HASH" },
            { "AttributeName": name, "KeyType": "HASH" },
        ])
    }

    #[test]
    fn the_index_s_own_faults_come_after() {
        let range_only = json!([{ "AttributeName": "g", "KeyType": "RANGE" }]);
        for (what, keys) in [
            ("range only", range_only),
            ("undefined", hash("q")),
            ("repeated", repeated("g")),
        ] {
            let body = table(json!([
                gsi("gsi1", keys, false),
                gsi("gsi2", hash("h"), true)
            ]));
            assert_eq!(message(body), format!("{MISSING}gsi1"), "{what}");
        }
    }

    // The first three rows were measured on DynamoDB in us-east-1 on
    // 2026-12-10, twice each, and are recorded in
    // `tests/test_provisioned_gsi_throughput.py`. An index that names an
    // attribute twice answers its own sentence when it comes before the GSI
    // without throughput, and so does an LSI that does. The GSI that repeats a
    // name in the two GSI rows has two HASH elements of one name, a valid GSI
    // key shape, so those rows place the repeat against the throughput
    // sentence only. The LSI row, `[pk HASH, pk HASH]`, breaks the LSI key
    // schema rule too, because its second element is not RANGE, so that row
    // also places the repeat before that rule (2 of 2 on 2026-12-16). When the
    // GSI without throughput comes first and the repeat is in `gsi2`, the
    // throughput sentence answers (`the_index_s_own_faults_come_after` covers
    // the repeat in the GSI without throughput itself). The last row has no
    // GSI without throughput, and `h` is defined but not used: the
    // repeated-name sentence answers (measured on 2026-12-13, twice).
    #[test]
    fn a_repeated_name_is_answered_by_its_place_in_the_order() {
        let mut lsi = table(json!([gsi("gsi1", hash("g"), false)]));
        lsi["KeySchema"] = json!([
            { "AttributeName": "pk", "KeyType": "HASH" },
            { "AttributeName": "h", "KeyType": "RANGE" },
        ]);
        lsi["LocalSecondaryIndexes"] = json!([{
            "IndexName": "lsi1",
            "KeySchema": repeated("pk"),
            "Projection": { "ProjectionType": "KEYS_ONLY" },
        }]);
        let rows = [
            (
                "a repeat in an earlier GSI",
                table(json!([
                    gsi("gsi1", repeated("g"), true),
                    gsi("gsi2", hash("h"), false)
                ])),
                DUPLICATE_KEY_ATTRIBUTE.to_owned(),
            ),
            (
                "a repeat in a later GSI",
                table(json!([
                    gsi("gsi1", hash("g"), false),
                    gsi("gsi2", repeated("h"), true)
                ])),
                format!("{MISSING}gsi1"),
            ),
            (
                "a repeat in an LSI",
                lsi,
                DUPLICATE_KEY_ATTRIBUTE.to_owned(),
            ),
            (
                "a GSI with throughput that names an attribute twice",
                table(json!([gsi("gsi1", repeated("g"), true)])),
                DUPLICATE_KEY_ATTRIBUTE.to_owned(),
            ),
        ];
        for (what, body, expected) in rows {
            assert_eq!(message(body), expected, "{what}");
        }
    }

    #[test]
    fn an_earlier_gsi_s_faults_come_first() {
        let range_only = json!([{ "AttributeName": "g", "KeyType": "RANGE" }]);
        let shape = message(table(json!([
            gsi("gsi1", range_only, true),
            gsi("gsi2", hash("h"), false)
        ])));
        assert!(shape.contains("KeySchema"), "{shape}");
        let undefined = message(table(json!([
            gsi("gsi1", hash("q"), true),
            gsi("gsi2", hash("h"), false)
        ])));
        assert!(undefined.contains("Keys: [q]"), "{undefined}");
    }

    #[test]
    fn the_table_key_and_local_index_faults_come_first() {
        let mut undefined = table(json!([
            gsi("gsi1", hash("g"), false),
            gsi("gsi2", hash("h"), true)
        ]));
        undefined["KeySchema"] = hash("zz");
        assert!(message(undefined).contains("Keys: [zz]"));

        let mut no_range = table(json!([
            gsi("gsi1", hash("g"), false),
            gsi("gsi2", hash("h"), true)
        ]));
        no_range["LocalSecondaryIndexes"] = json!([{
            "IndexName": "lsi1",
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }, { "AttributeName": "g", "KeyType": "RANGE" }],
            "Projection": { "ProjectionType": "INCLUDE" },
        }]);
        assert!(message(no_range.clone()).contains("does not have a range key"));

        no_range["KeySchema"] = json!([
            { "AttributeName": "pk", "KeyType": "HASH" },
            { "AttributeName": "h", "KeyType": "RANGE" },
        ]);
        assert!(message(no_range).contains("ProjectionType is INCLUDE"));
    }

    #[test]
    fn an_empty_gsi_key_schema_keeps_its_answer() {
        let body = table(json!([
            gsi("gsi1", json!([]), false),
            gsi("gsi2", hash("h"), true)
        ]));
        assert!(message(body).contains("No defined key schema for index: gsi1"));
        // The empty key schema on another index than the one without throughput.
        let body = table(json!([
            gsi("gsi1", hash("g"), false),
            gsi("gsi2", json!([]), true)
        ]));
        assert!(message(body).contains("No defined key schema for index: gsi2"));
    }

    fn with_vector(vector: Value) -> Value {
        let mut body = table(json!([gsi("gsi1", hash("g"), false)]));
        body["VectorIndexes"] = json!([vector]);
        body
    }

    fn vector() -> Value {
        json!({
            "IndexName": "vidx",
            "Dimensions": 4,
            "DistanceFunction": "COSINE",
            "VectorAttribute": { "AttributeName": "emb" },
            "Projection": { "ProjectionType": "ALL" },
        })
    }

    #[test]
    fn vector_index_member_constraints_come_first() {
        let mut zero = vector();
        zero["Dimensions"] = json!(0);
        assert!(message(with_vector(zero)).contains("'vectorIndexes.1.member.dimensions'"));
        let mut short = vector();
        short["IndexName"] = json!("ab");
        assert!(message(with_vector(short)).contains("'vectorIndexes.1.member.indexName'"));
        let mut bare = vector();
        bare.as_object_mut().unwrap().remove("Projection");
        assert!(message(with_vector(bare)).contains("'vectorIndexes.1.member.projection'"));
    }

    #[test]
    fn an_empty_vector_attribute_name_comes_first() {
        let mut nameless = vector();
        nameless["VectorAttribute"] = json!({ "AttributeName": "" });
        assert_eq!(
            message(with_vector(nameless)),
            "VectorAttribute.AttributeName must not be empty"
        );
    }

    #[test]
    fn an_earlier_gsi_s_projection_comes_first() {
        let mut include = gsi("gsi1", hash("g"), true);
        include["Projection"] = json!({ "ProjectionType": "INCLUDE" });
        let body = table(json!([include, gsi("gsi2", hash("h"), false)]));
        assert_eq!(
            message(body),
            "One or more parameter values were invalid: ProjectionType is INCLUDE, but \
             NonKeyAttributes is not specified"
        );
    }

    #[test]
    fn an_undefined_table_key_comes_before_the_local_index_faults() {
        let mut body = table(json!([gsi("gsi1", hash("g"), false)]));
        body["KeySchema"] = json!([
            { "AttributeName": "pk", "KeyType": "HASH" },
            { "AttributeName": "sk", "KeyType": "RANGE" },
        ]);
        body["AttributeDefinitions"] = json!([
            { "AttributeName": "sk", "AttributeType": "S" },
            { "AttributeName": "g", "AttributeType": "S" },
            { "AttributeName": "l", "AttributeType": "S" },
        ]);
        body["LocalSecondaryIndexes"] = json!([{
            "IndexName": "lsi1",
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }, { "AttributeName": "l", "KeyType": "RANGE" }],
            "Projection": { "ProjectionType": "INCLUDE" },
        }]);
        assert!(message(body).contains("Keys: [sk, pk]"));
    }

    #[test]
    fn the_other_vector_index_rules_come_after() {
        let mut wide = vector();
        wide["Dimensions"] = json!(4097);
        assert_eq!(message(with_vector(wide)), format!("{MISSING}gsi1"));
        assert_eq!(message(with_vector(vector())), format!("{MISSING}gsi1"));
    }

    const SPECIFIED: &str = "One or more parameter values were invalid: ProvisionedThroughput \
                             should not be specified for index: ";

    fn on_demand(gsis: Value) -> Value {
        let mut body = table(gsis);
        body["BillingMode"] = json!("PAY_PER_REQUEST");
        body.as_object_mut()
            .unwrap()
            .remove("ProvisionedThroughput");
        body
    }

    fn keys(elements: &[(&str, &str)]) -> Value {
        elements
            .iter()
            .map(|(name, kind)| json!({ "AttributeName": name, "KeyType": kind }))
            .collect()
    }

    fn with_local(mut body: Value, lsi_keys: Value, projection: &str) -> Value {
        body["KeySchema"] = keys(&[("pk", "HASH"), ("sk", "RANGE")]);
        body["AttributeDefinitions"]
            .as_array_mut()
            .unwrap()
            .extend([json!({ "AttributeName": "sk", "AttributeType": "S" })]);
        body["LocalSecondaryIndexes"] = json!([{
            "IndexName": "lsi1",
            "KeySchema": lsi_keys,
            "Projection": { "ProjectionType": projection },
        }]);
        body
    }

    // Measured in us-east-1 on 2026-12-28, each request twice: on an on-demand
    // table, a GSI with throughput answers before its own key schema shape and
    // an undefined key of its own, and before the shape of a GSI listed after
    // it.
    #[test]
    fn an_on_demand_gsi_with_throughput_comes_before_its_own_shape() {
        let rows = [
            ("first key RANGE", keys(&[("g", "RANGE")])),
            (
                "HASH after RANGE",
                keys(&[("g", "HASH"), ("h", "RANGE"), ("pk", "HASH")]),
            ),
            (
                "five HASH",
                keys(&[
                    ("g", "HASH"),
                    ("h", "HASH"),
                    ("pk", "HASH"),
                    ("a", "HASH"),
                    ("b", "HASH"),
                ]),
            ),
            (
                "five RANGE",
                keys(&[
                    ("g", "HASH"),
                    ("h", "RANGE"),
                    ("pk", "RANGE"),
                    ("a", "RANGE"),
                    ("b", "RANGE"),
                    ("c", "RANGE"),
                ]),
            ),
            ("undefined and first key RANGE", keys(&[("q", "RANGE")])),
            ("own key repeated", repeated("g")),
        ];
        for (what, gsi_keys) in rows {
            let body = on_demand(json!([gsi("gsi1", gsi_keys, true)]));
            assert_eq!(
                message(body),
                format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST"),
                "{what}"
            );
        }
        let later_shape = on_demand(json!([
            gsi("gsi1", hash("h"), true),
            gsi("gsi2", keys(&[("g", "RANGE")]), false)
        ]));
        assert_eq!(
            message(later_shape),
            format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST")
        );
        let mut stream = on_demand(json!([gsi("gsi1", keys(&[("g", "RANGE")]), true)]));
        stream["StreamSpecification"] = json!({ "StreamEnabled": true });
        assert_eq!(
            message(stream),
            format!("{SPECIFIED}gsi1 when BillingMode is PAY_PER_REQUEST")
        );
    }

    // Measured in us-east-1 on 2026-12-28, each request twice: the index the
    // sentence names is the first GSI that has a throughput, past index 0.
    #[test]
    fn an_on_demand_gsi_with_throughput_past_the_first_is_named() {
        let rows = [
            (
                "G1",
                gsi("gsiA", hash("h"), false),
                gsi("gsiB", keys(&[("g", "RANGE")]), true),
                "gsiB",
            ),
            (
                "G2",
                gsi("gsiA", hash("h"), false),
                gsi("gsiB", hash("g"), true),
                "gsiB",
            ),
            (
                "G3",
                gsi("gsiA", hash("h"), false),
                gsi("gsiB", repeated("g"), true),
                "gsiB",
            ),
            (
                "G4",
                gsi("gsiA", hash("h"), true),
                gsi("gsiB", hash("g"), true),
                "gsiA",
            ),
            (
                "G5",
                gsi("gsiA", hash("h"), true),
                gsi("gsiB", keys(&[("g", "RANGE")]), true),
                "gsiA",
            ),
        ];
        for (what, first, second, named) in rows {
            assert_eq!(
                message(on_demand(json!([first, second]))),
                format!("{SPECIFIED}{named} when BillingMode is PAY_PER_REQUEST"),
                "{what}"
            );
        }
    }

    // The same measurements: an undefined table key, the faults of an LSI and
    // the faults of a GSI listed before answer first.
    #[test]
    fn an_on_demand_gsi_with_throughput_comes_after_the_earlier_faults() {
        let earlier_shape = on_demand(json!([
            gsi("gsi1", keys(&[("g", "RANGE")]), false),
            gsi("gsi2", hash("h"), true)
        ]));
        assert!(message(earlier_shape).contains("KeySchema"));
        let earlier_undefined = on_demand(json!([
            gsi("gsi1", hash("q"), false),
            gsi("gsi2", hash("h"), true)
        ]));
        assert!(message(earlier_undefined).contains("Keys: [q]"));
        let earlier_repeat = on_demand(json!([
            gsi("gsi1", repeated("g"), false),
            gsi("gsi2", hash("h"), true)
        ]));
        assert_eq!(message(earlier_repeat), DUPLICATE_KEY_ATTRIBUTE);
        let mut include = gsi("gsi1", hash("g"), false);
        include["Projection"] = json!({ "ProjectionType": "INCLUDE" });
        let earlier_projection = on_demand(json!([include, gsi("gsi2", hash("h"), true)]));
        assert!(message(earlier_projection).contains("ProjectionType is INCLUDE"));
        let mut undefined_table_key = on_demand(json!([gsi("gsi1", hash("g"), true)]));
        undefined_table_key["KeySchema"] = hash("zz");
        assert!(message(undefined_table_key).contains("Keys: [zz]"));

        let gsis = || on_demand(json!([gsi("gsi1", keys(&[("g", "RANGE")]), true)]));
        let rows = [
            (
                "LSI one element",
                with_local(gsis(), hash("pk"), "KEYS_ONLY"),
                "lsi1",
            ),
            (
                "LSI two HASH",
                with_local(gsis(), keys(&[("pk", "HASH"), ("h", "HASH")]), "KEYS_ONLY"),
                "second KeySchemaElement is not a RANGE",
            ),
            (
                "LSI other HASH",
                with_local(gsis(), keys(&[("g", "HASH"), ("h", "RANGE")]), "KEYS_ONLY"),
                "HASH key",
            ),
            (
                "LSI undefined key",
                with_local(gsis(), keys(&[("pk", "HASH"), ("q", "RANGE")]), "KEYS_ONLY"),
                "Keys: [q, pk]",
            ),
            (
                "LSI projection",
                with_local(gsis(), keys(&[("pk", "HASH"), ("h", "RANGE")]), "INCLUDE"),
                "ProjectionType is INCLUDE",
            ),
        ];
        for (what, body, expected) in rows {
            let answer = message(body);
            assert!(
                answer.contains(expected) && !answer.contains(SPECIFIED),
                "{what}: {answer}"
            );
        }
        let mut no_range = with_local(gsis(), keys(&[("pk", "HASH"), ("h", "RANGE")]), "KEYS_ONLY");
        no_range["KeySchema"] = hash("pk");
        assert!(message(no_range).contains("does not have a range key"));
    }
}
