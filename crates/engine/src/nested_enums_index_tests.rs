// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DynamoDB's answers to a `ProjectionType` outside its set in the index
//! overrides of `RestoreTableFromBackup` and in the GSIs of an `ImportTable`,
//! and the indexes of a `CreateTable` or `UpdateTable` with a null or missing
//! `ProjectionType` (measured in us-east-1 on 2026-12-25, each request twice).

use extenddb_core::error::DynamoDbError;
use serde_json::{Value, json};

use extenddb_core::validation::{IndexList, NullProjectionType};

use super::EnumFaults;

const PT_SET: &str = "Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]";
const BILLING_SET: &str = "Member must satisfy enum value set: [PROVISIONED, PAY_PER_REQUEST]";

fn clause(value: &str, path: &str, set: &str) -> String {
    format!("Value '{value}' at '{path}' failed to satisfy constraint: {set}")
}

fn pt(list: &str, n: usize, value: &str) -> String {
    clause(
        value,
        &format!("{list}.{n}.member.projection.projectionType"),
        PT_SET,
    )
}

fn index(projection_type: &str) -> Value {
    json!({"IndexName": "idx", "KeySchema": [], "Projection": {"ProjectionType": projection_type}})
}

fn message(faults: &EnumFaults) -> Option<String> {
    match faults.check() {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("{other:?}"),
    }
}

#[cfg(feature = "backup")]
#[test]
fn restore_overrides_list_billing_then_lsi_then_gsi() {
    const G: &str = "globalSecondaryIndexOverride";
    const L: &str = "localSecondaryIndexOverride";
    let rows = [
        (
            json!({"GlobalSecondaryIndexOverride": [index("all")]}),
            vec![pt(G, 1, "all")],
        ),
        (
            json!({"LocalSecondaryIndexOverride": [index("")]}),
            vec![pt(L, 1, "")],
        ),
        (
            json!({"GlobalSecondaryIndexOverride": [index("all")],
                   "LocalSecondaryIndexOverride": [index("keys_only")]}),
            vec![pt(L, 1, "keys_only"), pt(G, 1, "all")],
        ),
        (
            json!({"BillingModeOverride": "BOGUS",
                   "GlobalSecondaryIndexOverride": [index("all")],
                   "LocalSecondaryIndexOverride": [index("x")]}),
            vec![
                clause("BOGUS", "billingModeOverride", BILLING_SET),
                pt(L, 1, "x"),
                pt(G, 1, "all"),
            ],
        ),
        (
            json!({"GlobalSecondaryIndexOverride": [index("ALL"), index("x")]}),
            vec![pt(G, 2, "x")],
        ),
        (
            json!({"GlobalSecondaryIndexOverride": [null, index("x")]}),
            vec![pt(G, 2, "x")],
        ),
    ];
    for (mut body, clauses) in rows {
        let label = body.to_string();
        let faults = EnumFaults::restore_overrides(&mut body).expect("no member of the wrong type");
        let count = clauses.len();
        let want = format!(
            "{count} validation error{} detected: {}",
            if count == 1 { "" } else { "s" },
            clauses.join("; ")
        );
        assert_eq!(message(&faults).as_deref(), Some(want.as_str()), "{label}");
    }
}

/// The parse that follows reads no value outside its set. A bad billing
/// mode reads as PROVISIONED: the parse refusals wait behind the record.
#[cfg(feature = "backup")]
#[test]
fn restore_overrides_leave_values_the_parse_reads() {
    let mut body = json!({"BillingModeOverride": "BOGUS",
                          "GlobalSecondaryIndexOverride": [index("x")],
                          "LocalSecondaryIndexOverride": [index("ALL")]});
    EnumFaults::restore_overrides(&mut body).expect("no member of the wrong type");
    assert_eq!(body["BillingModeOverride"], "PROVISIONED");
    assert_eq!(
        body["GlobalSecondaryIndexOverride"][0]["Projection"]["ProjectionType"],
        "ALL"
    );
    let mut valid = json!({"BillingModeOverride": "PROVISIONED",
                           "GlobalSecondaryIndexOverride": [index("KEYS_ONLY")]});
    let before = valid.clone();
    assert_eq!(
        message(&EnumFaults::restore_overrides(&mut valid).expect("no member of the wrong type")),
        None
    );
    assert_eq!(valid, before);
}

#[test]
fn import_table_lists_gsis_then_billing_then_input_format() {
    const G: &str = "tableCreationParameters.globalSecondaryIndexes";
    let mut body = json!({
        "InputFormat": "BOGUS",
        "TableCreationParameters": {
            "BillingMode": "BOGUS",
            "GlobalSecondaryIndexes": [index("x"), index("y")],
        },
    });
    let faults = EnumFaults::import_table(&mut body).expect("no member of the wrong type");
    let want = [
        pt(G, 1, "x"),
        pt(G, 2, "y"),
        clause("BOGUS", "tableCreationParameters.billingMode", BILLING_SET),
        clause(
            "BOGUS",
            "inputFormat",
            "Member must satisfy enum value set: [CSV, ION, DYNAMODB_JSON]",
        ),
    ];
    assert_eq!(
        message(&faults),
        Some(format!("4 validation errors detected: {}", want.join("; ")))
    );
    let mut valid = json!({"InputFormat": "ION",
                           "TableCreationParameters": {"GlobalSecondaryIndexes": [index("INCLUDE")]}});
    assert_eq!(
        message(&EnumFaults::import_table(&mut valid).expect("no member of the wrong type")),
        None
    );
}

#[test]
fn null_or_missing_projection_types_are_recorded_with_a_stand_in() {
    let keys = json!([{"AttributeName": "g", "KeyType": "HASH"}]);
    let gsi = |projection: Value| json!({"IndexName": "idx", "KeySchema": keys, "Projection": projection});
    let mut body = json!({
        "LocalSecondaryIndexes": [gsi(json!({}))],
        "GlobalSecondaryIndexes": [
            gsi(json!({"ProjectionType": "ALL"})),
            gsi(json!({"NonKeyAttributes": ["n"]})),
            gsi(json!({"ProjectionType": null})),
            {"IndexName": "no-projection", "KeySchema": keys},
        ],
    });
    let faults = EnumFaults::create_table(&mut body).expect("no member of the wrong type");
    let at = |list, position| NullProjectionType { list, position };
    assert_eq!(
        faults.null_projections(),
        [
            at(IndexList::Local, 0),
            at(IndexList::Global, 1),
            at(IndexList::Global, 2)
        ]
    );
    // An index without a `Projection` is the typed read's, and the member
    // constraints name it.
    assert_eq!(
        message(&faults),
        Some(
            "1 validation error detected: Value null at \
             'globalSecondaryIndexes.4.member.projection' failed to satisfy constraint: Member \
             must not be null"
                .to_owned()
        )
    );
    let types: Vec<&Value> = body["GlobalSecondaryIndexes"]
        .as_array()
        .expect("a list")
        .iter()
        .map(|g| &g["Projection"]["ProjectionType"])
        .collect();
    assert_eq!(
        types,
        [
            &json!("ALL"),
            &json!("INCLUDE"),
            &json!("KEYS_ONLY"),
            &Value::Null
        ]
    );
    assert_eq!(
        body["LocalSecondaryIndexes"][0]["Projection"]["ProjectionType"],
        "KEYS_ONLY"
    );

    let mut update = json!({"GlobalSecondaryIndexUpdates": [
        {"Delete": {"IndexName": "old"}},
        {"Create": gsi(json!({}))},
    ]});
    let faults = EnumFaults::update_table(&mut update).expect("no member of the wrong type");
    assert_eq!(faults.null_projections(), [at(IndexList::Global, 1)]);

    let mut vectors = json!({
        "VectorIndexes": [gsi(json!({"NonKeyAttributes": []}))],
        "GlobalSecondaryIndexes": [gsi(json!({"NonKeyAttributes": []}))],
    });
    let faults = EnumFaults::create_table(&mut vectors).expect("no member of the wrong type");
    assert_eq!(
        faults.null_projections(),
        [at(IndexList::Global, 0), at(IndexList::Vector, 0)]
    );
    // An empty NonKeyAttributes list gets KEYS_ONLY, which passes the
    // projection checks with it.
    assert_eq!(
        vectors["VectorIndexes"][0]["Projection"]["ProjectionType"],
        "KEYS_ONLY"
    );
    // A null name in NonKeyAttributes goes with the null ProjectionType
    // (measured 2026-12-28).
    let mut nulls = json!({"GlobalSecondaryIndexes": [
        gsi(json!({"ProjectionType": null, "NonKeyAttributes": [null]})),
    ]});
    let faults = EnumFaults::create_table(&mut nulls).expect("no member of the wrong type");
    assert_eq!(faults.null_projections(), [at(IndexList::Global, 0)]);
    assert_eq!(
        nulls["GlobalSecondaryIndexes"][0]["Projection"],
        json!({"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": []})
    );
    let mut vector_update = json!({"VectorIndexUpdates": [{"Create": gsi(json!({}))}]});
    let faults = EnumFaults::update_table(&mut vector_update).expect("no member of the wrong type");
    assert_eq!(faults.null_projections(), [at(IndexList::Vector, 0)]);

    #[cfg(feature = "backup")]
    {
        let mut restore = json!({"GlobalSecondaryIndexOverride": [gsi(json!({}))]});
        assert!(
            EnumFaults::restore_overrides(&mut restore)
                .expect("no member of the wrong type")
                .null_projections()
                .is_empty()
        );
    }
}

/// A member of the wrong JSON type answers first, before a record that
/// holds only a null ProjectionType, and before the restore and import
/// records (measured 2026-12-25: live answers SerializationException).
#[test]
fn a_member_of_the_wrong_type_answers_before_the_record() {
    let wrong = |result: Result<EnumFaults, DynamoDbError>| {
        matches!(result, Err(DynamoDbError::SerializationException(_)))
    };
    let null = json!({"ProjectionType": null});
    let mut create = json!({"GlobalSecondaryIndexes": [{"IndexName": "idx", "Projection": null}],
                            "SSESpecification": {"Enabled": 5}});
    create["GlobalSecondaryIndexes"][0]["Projection"] = null.clone();
    assert!(wrong(EnumFaults::create_table(&mut create)));
    let mut create = json!({"LocalSecondaryIndexes": [{"IndexName": "idx", "Projection": {}}],
                            "ResourcePolicy": 5});
    assert!(wrong(EnumFaults::create_table(&mut create)));
    let mut update = json!({"GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": "idx",
                            "Projection": {}}}], "SSESpecification": {"Enabled": 5}});
    assert!(wrong(EnumFaults::update_table(&mut update)));
    #[cfg(feature = "backup")]
    {
        let mut restore = json!({"GlobalSecondaryIndexOverride": [index("x")],
                                 "SSESpecificationOverride": {"Enabled": 5}});
        assert!(wrong(EnumFaults::restore_overrides(&mut restore)));
        let mut restore = json!({"BillingModeOverride": "BOGUS",
                                 "ProvisionedThroughputOverride": "zz"});
        assert!(wrong(EnumFaults::restore_overrides(&mut restore)));
    }
    let mut import = json!({"TableCreationParameters": {"GlobalSecondaryIndexes": [index("x")],
                            "SSESpecification": {"Enabled": 5}}});
    assert!(wrong(EnumFaults::import_table(&mut import)));
    let mut import = json!({"InputFormat": "BOGUS", "TableCreationParameters": "x"});
    assert!(wrong(EnumFaults::import_table(&mut import)));
    // InputFormatOptions and FileSource of another JSON type (measured
    // 2026-12-28 for InputFormatOptions; FileSource is ExtendDB's own).
    for (member, value) in [
        ("InputFormatOptions", json!("zz")),
        ("InputFormatOptions", json!(5)),
        ("InputFormatOptions", json!({"Csv": "x"})),
        ("InputFormatOptions", json!({"Csv": {"Delimiter": 5}})),
        ("InputFormatOptions", json!({"Csv": {"HeaderList": 5}})),
        ("FileSource", json!("zz")),
        ("FileSource", json!({"Path": 5})),
    ] {
        let mut import = json!({"TableCreationParameters": {
            "GlobalSecondaryIndexes": [index("x")]}});
        import[member] = value;
        assert!(wrong(EnumFaults::import_table(&mut import)), "{member}");
    }
    let mut import =
        json!({"TableCreationParameters": {"GlobalSecondaryIndexes": [index("x"), "zz"]}});
    assert!(wrong(EnumFaults::import_table(&mut import)));
    let mut import = json!({"TableCreationParameters": {"GlobalSecondaryIndexes": [{"IndexName": "i",
                            "Projection": {}}], "SSESpecification": {"Enabled": 5}}});
    assert!(wrong(EnumFaults::import_table(&mut import)));
}

/// The restore lists a throughput below 1, write first, before the billing
/// and projection clauses (measured 2026-12-25).
#[cfg(feature = "backup")]
#[test]
fn restore_throughput_joins_the_record() {
    let mut restore = json!({
        "BillingModeOverride": "BOGUS",
        "ProvisionedThroughputOverride": {"ReadCapacityUnits": 0, "WriteCapacityUnits": 0},
        "GlobalSecondaryIndexOverride": [index("x")],
        "LocalSecondaryIndexOverride": [index("y")],
    });
    let faults = EnumFaults::restore_overrides(&mut restore).expect("no member of the wrong type");
    let at_least_one = "Member must have value greater than or equal to 1";
    let want = [
        clause(
            "0",
            "provisionedThroughputOverride.writeCapacityUnits",
            at_least_one,
        ),
        clause(
            "0",
            "provisionedThroughputOverride.readCapacityUnits",
            at_least_one,
        ),
        clause("BOGUS", "billingModeOverride", BILLING_SET),
        pt("localSecondaryIndexOverride", 1, "y"),
        pt("globalSecondaryIndexOverride", 1, "x"),
    ];
    assert_eq!(
        message(&faults),
        Some(format!("5 validation errors detected: {}", want.join("; ")))
    );
    let mut read_only = json!({"ProvisionedThroughputOverride": {"ReadCapacityUnits": 0,
                               "WriteCapacityUnits": 5}});
    let faults =
        EnumFaults::restore_overrides(&mut read_only).expect("no member of the wrong type");
    assert_eq!(
        message(&faults),
        Some(format!(
            "1 validation error detected: {}",
            clause(
                "0",
                "provisionedThroughputOverride.readCapacityUnits",
                at_least_one
            )
        ))
    );
    // A fraction truncates toward zero and a figure past the 64-bit range
    // saturates, as the service names them (measured 2026-12-28).
    for (sent, named) in [
        (json!(0.5), "0"),
        (json!(0.0), "0"),
        (json!(-1.5), "-1"),
        (json!(-1e30), "-9223372036854775808"),
    ] {
        let mut body = json!({"ProvisionedThroughputOverride": {"ReadCapacityUnits": sent,
                              "WriteCapacityUnits": 5}});
        let faults = EnumFaults::restore_overrides(&mut body).expect("no member of the wrong type");
        let want = clause(
            named,
            "provisionedThroughputOverride.readCapacityUnits",
            at_least_one,
        );
        assert_eq!(
            message(&faults),
            Some(format!("1 validation error detected: {want}")),
            "{sent}"
        );
    }
}

/// The import lists each enum member of its body (measured 2026-12-25).
#[test]
fn import_members_join_the_record() {
    let mut import = json!({
        "InputFormat": "BOGUS",
        "InputCompressionType": "BOGUS",
        "TableCreationParameters": {
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "Q"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "BOGUS"}],
            "BillingMode": "BOGUS",
            "SSESpecification": {"Enabled": true, "SSEType": "BOGUS"},
            "GlobalSecondaryIndexes": [index("x")],
        },
    });
    let faults = EnumFaults::import_table(&mut import).expect("no member of the wrong type");
    let t = "tableCreationParameters";
    let set = |values: &str| format!("Member must satisfy enum value set: [{values}]");
    let want = [
        pt(&format!("{t}.globalSecondaryIndexes"), 1, "x"),
        clause("BOGUS", &format!("{t}.billingMode"), BILLING_SET),
        clause(
            "BOGUS",
            &format!("{t}.sSESpecification.sSEType"),
            &set("AES256, KMS"),
        ),
        clause(
            "Q",
            &format!("{t}.attributeDefinitions.1.member.attributeType"),
            &set("B, N, S"),
        ),
        clause(
            "BOGUS",
            &format!("{t}.keySchema.1.member.keyType"),
            &set("HASH, RANGE"),
        ),
        clause("BOGUS", "inputCompressionType", &set("ZSTD, NONE, GZIP")),
        clause("BOGUS", "inputFormat", &set("CSV, ION, DYNAMODB_JSON")),
    ];
    assert_eq!(
        message(&faults),
        Some(format!("7 validation errors detected: {}", want.join("; ")))
    );
    let mut import_null = json!({"TableCreationParameters": {"GlobalSecondaryIndexes": [
        {"IndexName": "i", "Projection": {"ProjectionType": null}}]}});
    let faults = EnumFaults::import_table(&mut import_null).expect("no member of the wrong type");
    assert_eq!(message(&faults), None);
    assert_eq!(
        faults.null_projections(),
        [NullProjectionType {
            list: IndexList::Global,
            position: 0
        }]
    );
}
