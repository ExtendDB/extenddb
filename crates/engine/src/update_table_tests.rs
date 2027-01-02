// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the `UpdateTable` request checks.

use super::*;
use extenddb_core::validation::index_budget::projected_after_index_updates;
use extenddb_storage::error::StorageError;

/// Enabling a stream without a view type is refused with the service's
/// sentence; a view type, or a disable, passes this check.
#[test]
fn enabling_a_stream_without_a_view_type_is_refused() {
    let input = |spec: Value| -> UpdateTableInput {
        serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "StreamSpecification": spec,
        }))
        .unwrap()
    };
    match validate_stream_specification(&input(serde_json::json!({ "StreamEnabled": true })))
        .unwrap_err()
    {
        DynamoDbError::ValidationException(m) => assert_eq!(
            m,
            "One or more parameter values were invalid: If stream is being enabled then UpdateViewType is required"
        ),
        other => panic!("{other:?}"),
    }
    validate_stream_specification(&input(serde_json::json!({
        "StreamEnabled": true, "StreamViewType": "NEW_IMAGE"
    })))
    .unwrap();
    validate_stream_specification(&input(serde_json::json!({ "StreamEnabled": false }))).unwrap();
}

/// Measured 2026-10-24: a stream change beside a billing or throughput
/// change, beside an index create, or beside a deletion protection change is
/// refused with its own sentence; alone it is not. Measured 2026-11-11:
/// beside an index delete it answers the index sentence, beside an index
/// Update carrying WarmThroughput the WarmThroughput sentence, and beside an
/// index Update of ProvisionedThroughput it is not refused. A Create beside an
/// Update (not measured) answers the index sentence: any Create or Delete
/// decides it.
#[test]
fn a_stream_change_refuses_its_companions() {
    let with = |extra: &Value| -> UpdateTableInput {
        let mut body = serde_json::json!({
            "TableName": "t",
            "StreamSpecification": {"StreamEnabled": false},
        });
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        serde_json::from_value(body).unwrap()
    };
    let iops = "One or more parameter values were invalid: You cannot modify stream status while updating table IOPS";
    let index = "One or more parameter values were invalid: You cannot create or delete index while changing stream status";
    let warm = "One or more parameter values were invalid: WarmThroughput must be the only operation in the request";
    let protection = "One or more parameter values were invalid: DeletionProtection modification must be the only operation in the request";
    let units = serde_json::json!({"ReadCapacityUnits": 5, "WriteCapacityUnits": 5});
    let create = serde_json::json!({"Create": {
        "IndexName": "g",
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    }});
    let gsi = |update: Value| serde_json::json!({"GlobalSecondaryIndexUpdates": [update]});
    for (extra, expected) in [
        (
            serde_json::json!({"BillingMode": "PROVISIONED"}),
            Some(iops),
        ),
        (
            serde_json::json!({"ProvisionedThroughput": units}),
            Some(iops),
        ),
        (
            gsi(serde_json::json!({"Delete": {"IndexName": "g"}})),
            Some(index),
        ),
        (gsi(create.clone()), Some(index)),
        (
            serde_json::json!({"GlobalSecondaryIndexUpdates": [
                create,
                {"Update": {"IndexName": "h", "ProvisionedThroughput": units}}
            ]}),
            Some(index),
        ),
        (
            gsi(serde_json::json!({"Update": {"IndexName": "g", "ProvisionedThroughput": units}})),
            None,
        ),
        (
            gsi(serde_json::json!({"Update": {
                "IndexName": "g",
                "WarmThroughput": {"ReadUnitsPerSecond": 5, "WriteUnitsPerSecond": 5}
            }})),
            Some(warm),
        ),
        (
            serde_json::json!({"DeletionProtectionEnabled": true}),
            Some(protection),
        ),
        (serde_json::json!({}), None),
    ] {
        assert_eq!(
            stream_change_companion(&with(&extra), true),
            expected,
            "{extra}"
        );
    }
    let no_stream: UpdateTableInput =
        serde_json::from_value(serde_json::json!({"TableName": "t", "BillingMode": "PROVISIONED"}))
            .unwrap();
    assert_eq!(stream_change_companion(&no_stream, true), None);
    // A table that does not exist (measured 2026-12-24): the sentences stand
    // except for a billing mode change without ProvisionedThroughput.
    let missing = |extra: Value| stream_change_companion(&with(&extra), false);
    assert_eq!(
        missing(serde_json::json!({"BillingMode": "PAY_PER_REQUEST"})),
        None
    );
    assert_eq!(
        missing(serde_json::json!({"ProvisionedThroughput": units})),
        Some(iops)
    );
    assert_eq!(
        missing(serde_json::json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": units})),
        Some(iops)
    );
    assert_eq!(
        missing(
            serde_json::json!({"BillingMode": "PAY_PER_REQUEST", "DeletionProtectionEnabled": true})
        ),
        Some(protection)
    );
    assert_eq!(
        missing(serde_json::json!({"VectorIndexUpdates": [{"Delete": {"IndexName": "v"}}]})),
        Some(index)
    );
    // Measured 2026-12-30: protection answers ahead of an index WarmThroughput.
    let warm_update = serde_json::json!({"Update": {
        "IndexName": "g",
        "WarmThroughput": {"ReadUnitsPerSecond": 5, "WriteUnitsPerSecond": 5}
    }});
    let mut protected = gsi(warm_update.clone());
    protected["DeletionProtectionEnabled"] = Value::Bool(true);
    assert_eq!(missing(protected.clone()), Some(protection));
    assert_eq!(stream_change_companion(&with(&protected), true), Some(warm));
    assert_eq!(missing(gsi(warm_update)), Some(warm));
}

#[test]
fn a_missing_table_answers_the_index_sentence_beside_a_billing_mode() {
    // Measured 2026-12-30 on a table name no table carries, twice per row.
    let with = |extra: Value| -> UpdateTableInput {
        let mut request = serde_json::json!({
            "TableName": "t",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
        });
        request
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        serde_json::from_value(request).unwrap()
    };
    let units = serde_json::json!({"ReadCapacityUnits": 6, "WriteCapacityUnits": 6});
    let warm = serde_json::json!({"Update": {
        "IndexName": "w",
        "WarmThroughput": {"ReadUnitsPerSecond": 13000, "WriteUnitsPerSecond": 5000}
    }});
    let bare = serde_json::json!({"Update": {"IndexName": "b"}});
    let with_units =
        serde_json::json!({"Update": {"IndexName": "p", "ProvisionedThroughput": units}});
    let create = serde_json::json!({"Create": {
        "IndexName": "c",
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    }});
    let only = "One or more parameter values were invalid: WarmThroughput must be the only \
                operation in the request for index: ";
    let unspecified = "One or more parameter values were invalid: ProvisionedThroughput is not specified for index: ";
    for (extra, expected) in [
        (
            serde_json::json!({"BillingMode": "PAY_PER_REQUEST", "GlobalSecondaryIndexUpdates": [bare, warm]}),
            Some(format!("{only}w")),
        ),
        (
            serde_json::json!({"BillingMode": "PAY_PER_REQUEST", "DeletionProtectionEnabled": true,
                "GlobalSecondaryIndexUpdates": [warm]}),
            Some(format!("{only}w")),
        ),
        (
            serde_json::json!({"BillingMode": "PAY_PER_REQUEST", "GlobalSecondaryIndexUpdates": [bare]}),
            None,
        ),
        (
            serde_json::json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": units,
                "GlobalSecondaryIndexUpdates": [with_units, warm]}),
            Some(format!("{unspecified}w")),
        ),
        (
            serde_json::json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": units,
                "GlobalSecondaryIndexUpdates": [create]}),
            Some(format!("{unspecified}c")),
        ),
        (
            serde_json::json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": units,
                "GlobalSecondaryIndexUpdates": [with_units]}),
            None,
        ),
        (
            serde_json::json!({"ProvisionedThroughput": units, "GlobalSecondaryIndexUpdates": [warm]}),
            None,
        ),
    ] {
        assert_eq!(
            missing_table_index_sentence(&with(extra.clone())),
            expected,
            "{extra}"
        );
    }
    let mut no_stream = with(serde_json::json!({"BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexUpdates": [warm]}));
    no_stream.stream_specification = None;
    assert_eq!(missing_table_index_sentence(&no_stream), None);
}

#[test]
fn projected_total_counts_kept_indexes_and_created_ones() {
    use extenddb_core::types::{
        GsiDescription, LsiDescription, Projection, ProjectionType, TableDescription,
    };
    let include = |n: usize| Projection {
        projection_type: ProjectionType::Include,
        non_key_attributes: Some((0..n).map(|i| format!("a{i}")).collect()),
    };
    let existing = TableDescription {
        global_secondary_indexes: Some(vec![
            GsiDescription {
                index_name: "kept".to_owned(),
                key_schema: Vec::new(),
                projection: include(30),
                index_status: "ACTIVE".to_owned(),
                provisioned_throughput: None,
                index_size_bytes: 0,
                item_count: 0,
                index_arn: String::new(),
                warm_throughput: None,
                warm_throughput_record: None,
            },
            GsiDescription {
                index_name: "dropped".to_owned(),
                key_schema: Vec::new(),
                projection: include(50),
                index_status: "ACTIVE".to_owned(),
                provisioned_throughput: None,
                index_size_bytes: 0,
                item_count: 0,
                index_arn: String::new(),
                warm_throughput: None,
                warm_throughput_record: None,
            },
        ]),
        local_secondary_indexes: Some(vec![LsiDescription {
            index_name: "lsi".to_owned(),
            key_schema: Vec::new(),
            projection: include(20),
            index_size_bytes: 0,
            item_count: 0,
            index_arn: String::new(),
        }]),
        ..Default::default()
    };
    let create = |n: usize| {
        serde_json::json!({ "Create": {
            "IndexName": "new", "KeySchema": [],
            "Projection": serde_json::to_value(include(n)).unwrap(),
        }})
    };
    let delete = serde_json::json!({ "Delete": { "IndexName": "dropped" } });
    let gsi_updates = |updates: serde_json::Value| -> UpdateTableInput {
        serde_json::from_value(
            serde_json::json!({"TableName": "t", "GlobalSecondaryIndexUpdates": updates}),
        )
        .unwrap()
    };

    let one = gsi_updates(serde_json::json!([create(1)]));
    assert_eq!(projected_after_index_updates(&existing, &one), 101);
    let with_delete = gsi_updates(serde_json::json!([create(1), delete]));
    assert_eq!(projected_after_index_updates(&existing, &with_delete), 51);
    assert!(
        extenddb_core::validation::validate_projected_attribute_total(
            projected_after_index_updates(&existing, &one)
        )
        .is_err()
    );
}

/// A table's vector indexes, and a created one, count in the budget: an
/// `INCLUDE` index of 19 names adds 20, a created `KEYS_ONLY` index adds its
/// vector attribute and a created `ALL` index adds nothing (measured
/// 2026-12-17).
#[test]
fn projected_total_counts_the_vector_indexes() {
    let vector = |name: &str, projection: serde_json::Value| {
        serde_json::json!({
            "IndexName": name, "VectorAttribute": {"AttributeName": format!("{name}-emb")},
            "Dimensions": 4, "DistanceFunction": "COSINE", "Projection": projection,
        })
    };
    let names: Vec<String> = (0..19).map(|i| format!("v{i}")).collect();
    let mut description = vector(
        "vix",
        serde_json::json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": names}),
    );
    let fields = description.as_object_mut().unwrap();
    fields.insert("IndexStatus".to_owned(), serde_json::json!("ACTIVE"));
    fields.insert("IndexSizeBytes".to_owned(), serde_json::json!(0));
    fields.insert("ItemCount".to_owned(), serde_json::json!(0));
    fields.insert("IndexArn".to_owned(), serde_json::json!("arn"));
    let existing = extenddb_core::types::TableDescription {
        vector_indexes: Some(vec![serde_json::from_value(description).unwrap()]),
        ..Default::default()
    };
    let vector_create = |projection: serde_json::Value| -> UpdateTableInput {
        serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "VectorIndexUpdates": [{"Create": vector("new", projection)}],
        }))
        .unwrap()
    };
    let keys_only = vector_create(serde_json::json!({"ProjectionType": "KEYS_ONLY"}));
    assert_eq!(projected_after_index_updates(&existing, &keys_only), 21);
    let all = vector_create(serde_json::json!({"ProjectionType": "ALL"}));
    assert_eq!(projected_after_index_updates(&existing, &all), 20);
}

/// A GSI `Create` past 20 GSIs and vector indexes is refused (measured
/// 2026-12-19). A table that is not ACTIVE and a name that an index of the
/// table holds, an LSI's included, are left to the store; the service answers
/// a table that is CREATING and such a name first. While a GSI or a vector
/// index is not ACTIVE, a `Create` past the limit gets the one online index
/// limit, as the service answers with a vector index CREATING; below the
/// limit it is left to the store. A table that an earlier release let grow
/// past the limit takes a request with no counted `Create`.
#[test]
fn a_gsi_create_past_the_limit_is_refused() {
    use extenddb_core::types::{IndexStatus, ONLINE_INDEX_LIMIT, TableDescription, TableStatus};
    let gsi = |i: usize| {
        serde_json::from_value(serde_json::json!({
            "IndexName": format!("gix{i}"), "KeySchema": [],
            "Projection": {"ProjectionType": "KEYS_ONLY"}, "IndexStatus": "ACTIVE",
            "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "arn",
        }))
        .unwrap()
    };
    let vector = |i: usize| {
        serde_json::from_value(serde_json::json!({
            "IndexName": format!("vix{i}"), "VectorAttribute": {"AttributeName": format!("e{i}")},
            "Dimensions": 4, "DistanceFunction": "COSINE", "IndexStatus": "ACTIVE",
            "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "arn",
        }))
        .unwrap()
    };
    let table = |gsis: usize, vectors: usize| TableDescription {
        table_status: TableStatus::Active,
        global_secondary_indexes: Some((0..gsis).map(gsi).collect()),
        vector_indexes: (vectors > 0).then(|| (0..vectors).map(vector).collect()),
        ..Default::default()
    };
    let create = |name: &str| -> UpdateTableInput {
        serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": name,
                "KeySchema": [{"AttributeName": "u", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}}}],
        }))
        .unwrap()
    };
    let mut table_creating = table(20, 0);
    table_creating.table_status = TableStatus::Creating;
    let gsi_creating = |gsis: usize| {
        let mut t = table(gsis, 0);
        t.global_secondary_indexes.as_mut().unwrap()[gsis - 1].index_status = "CREATING".to_owned();
        t
    };
    let mut vector_creating = table(19, 1);
    vector_creating.vector_indexes.as_mut().unwrap()[0].index_status = IndexStatus::Creating;
    let mut with_lsis = table(20, 0);
    with_lsis.local_secondary_indexes = serde_json::from_value(serde_json::json!([
        {"IndexName": "lsi0", "KeySchema": [], "Projection": {"ProjectionType": "KEYS_ONLY"},
         "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "arn"},
    ]))
    .unwrap();
    let limit = |n: usize| {
        Some(format!(
            "Subscriber limit exceeded: Number of global secondary indexes exceeds per-table \
             limit of {n}"
        ))
    };
    let online = Some(ONLINE_INDEX_LIMIT.to_owned());
    let rows = [
        (table(20, 0), "gixnew", 20, limit(20)),
        (table(19, 1), "gixnew", 20, limit(20)),
        (table(15, 5), "gixnew", 20, limit(20)),
        (table(19, 0), "gixnew", 20, None),
        (table(20, 0), "gix0", 20, None),
        (table(19, 1), "vix0", 20, None),
        (with_lsis, "lsi0", 20, None),
        (table_creating, "gixnew", 20, None),
        (gsi_creating(20), "gixnew", 20, online.clone()),
        (gsi_creating(19), "gixnew", 20, None),
        (vector_creating, "gixnew", 20, online),
        (table(2, 0), "gixnew", 2, limit(2)),
        (table(21, 0), "gix0", 20, None),
    ];
    let mut wrong = Vec::new();
    for (row, (existing, name, max, want)) in rows.into_iter().enumerate() {
        let got = refuse_past_the_gsi_limit(&create(name), &existing, max).map_err(|e| match e {
            DynamoDbError::LimitExceededException(m) => m,
            other => panic!("expected LimitExceededException, got {other:?}"),
        });
        if got.as_ref().err() != want.as_ref() {
            wrong.push((row, name, got.err()));
        }
    }
    assert!(wrong.is_empty(), "rows that differ: {wrong:#?}");
}

/// The key schema of `keys` ("a b": a HASH, b RANGE).
fn key_schema_of(keys: &str) -> Value {
    keys.split(' ')
        .zip(["HASH", "RANGE"])
        .map(|(a, k)| serde_json::json!({"AttributeName": a, "KeyType": k}))
        .collect()
}

/// The table of the redefinition rows: ACTIVE and `PAY_PER_REQUEST`, keyed on
/// pk and sk, with the GSIs gsi on g and gs and by-ls on ls, and the LSIs lsi
/// on pk and l and lsi2 on pk and ls, every attribute S.
fn redefinition_table() -> extenddb_core::types::TableDescription {
    use serde_json::{from_value, json};
    let index = |name: &str, keys: &str| {
        json!({"IndexName": name, "IndexStatus": "ACTIVE", "KeySchema": key_schema_of(keys),
               "Projection": {"ProjectionType": "KEYS_ONLY"},
               "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "arn"})
    };
    extenddb_core::types::TableDescription {
        table_status: extenddb_core::types::TableStatus::Active,
        billing_mode_summary: Some(from_value(json!({"BillingMode": "PAY_PER_REQUEST"})).unwrap()),
        key_schema: from_value(key_schema_of("pk sk")).unwrap(),
        attribute_definitions: ["pk", "sk", "g", "gs", "l", "ls"]
            .map(|a| from_value(json!({"AttributeName": a, "AttributeType": "S"})).unwrap())
            .to_vec(),
        global_secondary_indexes: from_value(json!([index("gsi", "g gs"), index("by-ls", "ls")]))
            .unwrap(),
        local_secondary_indexes: from_value(json!([index("lsi", "pk l"), index("lsi2", "pk ls")]))
            .unwrap(),
        ..Default::default()
    }
}

/// A GSI `Create` of `name` keyed on `keys` ("a b": a HASH, b RANGE), with
/// the definitions `defs` ("a:N b:S").
fn redefining_gsi_create(name: &str, keys: &str, defs: &str) -> UpdateTableInput {
    let defs: Vec<_> = defs
        .split(' ')
        .map(|d| d.split_once(':').unwrap())
        .map(|(a, t)| serde_json::json!({"AttributeName": a, "AttributeType": t}))
        .collect();
    serde_json::from_value(serde_json::json!({
        "TableName": "t", "AttributeDefinitions": defs,
        "GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": name,
            "KeySchema": key_schema_of(keys), "Projection": {"ProjectionType": "KEYS_ONLY"}}}],
    }))
    .unwrap()
}

/// A vector index `Create` of `name` on `attribute`, with 3 dimensions.
fn vector_create_on(name: &str, attribute: &str) -> UpdateTableInput {
    serde_json::from_value(serde_json::json!({
        "TableName": "t",
        "VectorIndexUpdates": [{"Create": {"IndexName": name,
            "VectorAttribute": {"AttributeName": attribute}, "Dimensions": 3,
            "DistanceFunction": "COSINE", "Projection": {"ProjectionType": "KEYS_ONLY"}}}],
    }))
    .unwrap()
}

/// The message of `refuse_redefined_key_attributes` for `input` on
/// `existing`, or `None` where the check passes.
fn redefinition(
    input: &UpdateTableInput,
    existing: &extenddb_core::types::TableDescription,
) -> Option<String> {
    refuse_redefined_key_attributes(input, existing)
        .err()
        .map(|e| match e {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("expected ValidationException, got {other:?}"),
        })
}

/// The service's redefinition text with the existing element `old`
/// (name:type:key type) and the new schema `new`.
fn redefined(old: &str, new: &str) -> String {
    format!(
        "One or more parameter values were invalid: Attributes cannot be redefined. Please check \
         that your attribute has the same type as previously defined. Existing schema: \
         Schema:[SchemaElement: key{{{old}}}] New schema: {new}"
    )
}

/// A GSI `Create` whose key attribute the table has with another type gets
/// the service's redefinition text, whether or not an index of the table
/// holds its name (measured in us-east-1 on 2026-12-20, 2027-01-01 and
/// 2027-01-02). A changed definition that the created index does not use,
/// the same type, and a new attribute are left to the later checks.
#[test]
fn a_gsi_create_that_redefines_a_key_attribute_is_refused() {
    let existing = redefinition_table();
    let mut wrong = Vec::new();
    // The index name, its keys, the definitions, and the existing and the
    // new element of the text, or "" where the check passes.
    for [name, keys, defs, want] in [
        ["gsi", "g", "g:N", "g:S:HASH g:N:HASH"],
        ["new", "g", "g:N", "g:S:HASH g:N:HASH"],
        ["gsi", "g gs", "g:N gs:S", "g:S:HASH g:N:HASH"],
        ["gsi", "g gs", "g:S gs:N", "gs:S:RANGE gs:N:RANGE"],
        ["gsi", "g gs", "g:N gs:N", "g:S:HASH g:N:HASH"],
        ["gsi", "pk", "pk:N", "pk:S:HASH pk:N:HASH"],
        ["gsi", "sk", "sk:N", "sk:S:RANGE sk:N:HASH"],
        ["gsi", "g r", "g:N r:S", "g:S:HASH g:N:HASH"],
        ["gsi", "pk g", "pk:S g:N", "g:S:HASH g:N:RANGE"],
        ["new", "ls", "ls:N", "ls:S:HASH ls:N:HASH"],
        ["gsi", "pk", "pk:S g:N", ""],
        ["gsi", "g", "g:S", ""],
        ["new", "x", "x:N", ""],
    ] {
        let want = want
            .split_once(' ')
            .map(|(old, new)| redefined(old, &format!("Schema:[SchemaElement: key{{{new}}}]")));
        let got = redefinition(&redefining_gsi_create(name, keys, defs), &existing);
        if got != want {
            wrong.push((name, keys, defs, got));
        }
    }
    assert!(wrong.is_empty(), "rows that differ: {wrong:#?}");
}

/// A vector index `Create` whose vector attribute a key schema of the table
/// holds gets the service's redefinition text, whether or not an index of
/// the table holds its name (measured in us-east-1 on 2026-12-15 (#2300),
/// 2026-12-20 and 2027-01-02).
#[test]
fn a_vector_index_create_on_a_key_attribute_is_refused() {
    let existing = redefinition_table();
    let mut wrong = Vec::new();
    // The index name, the vector attribute, and the existing element of the
    // text, or "" where the check passes.
    for [name, attribute, old] in [
        ["gsi", "g", "g:S:HASH"],
        ["new", "g", "g:S:HASH"],
        ["new", "pk", "pk:S:HASH"],
        ["new", "l", "l:S:RANGE"],
        ["new", "ls", "ls:S:HASH"],
        ["new", "emb", ""],
    ] {
        let new = format!("VectorIndexSchema:[VectorAttribute: key{{{attribute}:L:3}}]");
        let want = (!old.is_empty()).then(|| redefined(old, &new));
        let got = redefinition(&vector_create_on(name, attribute), &existing);
        if got != want {
            wrong.push((name, attribute, got));
        }
    }
    assert!(wrong.is_empty(), "rows that differ: {wrong:#?}");
}

/// The check leaves a table that is not ACTIVE to the stores, as
/// `refuse_past_the_gsi_limit` does. It also leaves a table with a GSI or a
/// vector index that is not ACTIVE, where the service answers the one online
/// index limit first while a GSI builds. And it leaves a vector index
/// `Create` on a table that stays PROVISIONED, which the service answers
/// with the `PAY_PER_REQUEST` rule first. A GSI `Create` on a PROVISIONED
/// table is still refused. The service's answers were measured in us-east-1
/// on 2027-01-02.
#[test]
fn the_redefinition_check_leaves_some_requests_to_the_stores() {
    use extenddb_core::types::TableStatus;
    let mut creating = redefinition_table();
    creating.table_status = TableStatus::Creating;
    let mut deleting = redefinition_table();
    deleting.table_status = TableStatus::Deleting;
    let mut gsi_building = redefinition_table();
    gsi_building.global_secondary_indexes.as_mut().unwrap()[1].index_status = "CREATING".to_owned();
    let mut vector_building = redefinition_table();
    vector_building.vector_indexes = serde_json::from_value(serde_json::json!([{
        "IndexName": "vx", "VectorAttribute": {"AttributeName": "emb"}, "Dimensions": 3,
        "DistanceFunction": "COSINE", "IndexStatus": "CREATING",
        "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "arn"}]))
    .unwrap();
    let mut provisioned = redefinition_table();
    provisioned.billing_mode_summary = None;
    let gsi = redefining_gsi_create("new", "g", "g:N");
    let vector = vector_create_on("new", "pk");
    // The table, the request, and whether the check refuses it.
    let rows = [
        ("creating, gsi", &creating, &gsi, false),
        ("deleting, vector", &deleting, &vector, false),
        ("gsi building, gsi", &gsi_building, &gsi, false),
        ("gsi building, vector", &gsi_building, &vector, false),
        ("vector building, gsi", &vector_building, &gsi, false),
        ("provisioned, vector", &provisioned, &vector, false),
        ("provisioned, gsi", &provisioned, &gsi, true),
    ];
    let wrong: Vec<_> = rows
        .iter()
        .filter(|(_, table, input, refused)| redefinition(input, table).is_some() != *refused)
        .map(|(row, ..)| row)
        .collect();
    assert!(wrong.is_empty(), "rows that differ: {wrong:?}");
}

/// On a `PAY_PER_REQUEST` table with 20 GSIs that project 100 attributes, an
/// index `Update` that carries nothing answers before a GSI `Create` past the
/// limit, one past the limit and the budget, and an index `Update` with
/// `WarmThroughput` of an index the table does not have, in either list
/// order. Main gave that answer beside the `Create` within the budget, and
/// the budget text beside the one over it. Beside the `Create`, the service
/// answered either this text or the count text (measured in us-east-1 on
/// 2026-12-19 and 2026-12-20). An index `Update` with only
/// `OnDemandThroughput` answers after the count, as the service answered
/// beside both `Create`s in either order (2026-12-20), and alone gets
/// ExtendDB's "not yet supported".
#[tokio::test]
async fn an_index_update_without_warm_throughput_beside_the_gsi_limit() {
    use serde_json::json;
    let dir = tempfile::tempdir().expect("a scratch directory");
    let ctx = crate::test_context::catalog_context(&dir).await;
    let gsis: Vec<serde_json::Value> = (0..20)
        .map(|i| {
            let names: Vec<String> = (0..5).map(|k| format!("a{i}-{k}")).collect();
            json!({"IndexName": format!("gix{i}"),
                   "KeySchema": [{"AttributeName": "gsi", "KeyType": "HASH"}],
                   "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": names}})
        })
        .collect();
    crate::handle_create_table(
        json!({"TableName": "twenty", "BillingMode": "PAY_PER_REQUEST",
               "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
               "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"},
                                        {"AttributeName": "gsi", "AttributeType": "S"}],
               "GlobalSecondaryIndexes": gsis}),
        &ctx,
    )
    .await
    .expect("CreateTable");
    let create = |projection: serde_json::Value| {
        json!({"Create": {"IndexName": "gixnew", "Projection": projection,
                          "KeySchema": [{"AttributeName": "u", "KeyType": "HASH"}]}})
    };
    let keys_only = create(json!({"ProjectionType": "KEYS_ONLY"}));
    let over_budget = create(json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["n0"]}));
    let bare = json!({"Update": {"IndexName": "gix0"}});
    let missing = json!({"Update": {"IndexName": "gix-missing",
        "WarmThroughput": {"ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1}}});
    let on_demand = json!({"Update": {"IndexName": "gix0",
        "OnDemandThroughput": {"MaxReadRequestUnits": 1000, "MaxWriteRequestUnits": 1000}}});
    let bare_text = (
        "ValidationException",
        "One or more parameter values were invalid: The only Updates for index: gix0 when \
         TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput",
    );
    let count_text = (
        "LimitExceededException",
        "Subscriber limit exceeded: Number of global secondary indexes exceeds per-table limit \
         of 20",
    );
    let not_yet = (
        "ValidationException",
        "UpdateGlobalSecondaryIndex is not yet supported",
    );
    let mut wrong = Vec::new();
    for (updates, want) in [
        (vec![keys_only.clone(), bare.clone()], bare_text),
        (vec![bare.clone(), keys_only.clone()], bare_text),
        (vec![over_budget.clone(), bare.clone()], bare_text),
        (vec![bare.clone(), over_budget.clone()], bare_text),
        (vec![bare.clone(), missing.clone()], bare_text),
        (vec![missing, bare], bare_text),
        (vec![on_demand.clone(), keys_only.clone()], count_text),
        (vec![keys_only, on_demand.clone()], count_text),
        (vec![on_demand.clone(), over_budget.clone()], count_text),
        (vec![over_budget, on_demand.clone()], count_text),
        (vec![on_demand], not_yet),
    ] {
        let mut request = json!({"TableName": "twenty", "GlobalSecondaryIndexUpdates": updates});
        if updates.iter().any(|u| u.get("Create").is_some()) {
            request["AttributeDefinitions"] = json!([{"AttributeName": "u", "AttributeType": "S"}]);
        }
        let got = handle_update_table(request, &ctx).await.err().map(|e| {
            (
                e.status_code(),
                e.error_type().to_owned(),
                e.message().to_owned(),
            )
        });
        if got.as_ref().map(|(s, t, m)| (*s, t.as_str(), m.as_str())) != Some((400, want.0, want.1))
        {
            wrong.push((updates, got));
        }
    }
    assert!(wrong.is_empty(), "rows that differ: {wrong:#?}");
}

/// A backend that cannot serve the request reports a 400, not a 500.
///
/// This arm was missing while CreateTable had it, so the same refusal
/// answered differently depending on which operation carried it. It matters
/// for a backend whose vector capability is decided at runtime rather than at
/// compile time: its refusal arrives through this path.
#[test]
fn an_unsupported_feature_is_a_validation_exception() {
    let err = update_table_err_to_dynamo(
        StorageError::Unsupported("Vector indexes are not supported here".to_owned()),
        "t",
    );
    match err {
        DynamoDbError::ValidationException(msg) => {
            assert_eq!(msg, "Vector indexes are not supported here");
        }
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

/// The backend's whole message survives, unwrapped and unprefixed, because
/// the service's own wording for this case names both the table and the index
/// and no layer above the backend knows either.
#[test]
fn a_resource_in_use_refusal_keeps_the_backend_message() {
    let measured = extenddb_core::types::vector_index_delete_in_allocation_phase("t", "vidx");
    let err = update_table_err_to_dynamo(StorageError::IndexesInUse(measured.clone()), "t");
    match err {
        DynamoDbError::ResourceInUseException(msg) => assert_eq!(msg, measured),
        other => panic!("expected ResourceInUseException, got {other:?}"),
    }
}

/// The measured whole string, byte for byte, from probe P2 on 2026-08-19.
#[test]
fn the_allocation_phase_refusal_is_the_measured_whole_string() {
    assert_eq!(
        extenddb_core::types::vector_index_delete_in_allocation_phase(
            "eddbprobe-backfill",
            "vidx2"
        ),
        "Attempt to change a resource which is still in use: Index creation is in resource \
         allocation phase. Retry deletion during backfilling phase or when the index is \
         active. Table: eddbprobe-backfill Index: vidx2"
    );
}

/// A genuine fault still reports a 500 and is still logged as one.
#[test]
fn an_internal_failure_is_still_an_internal_server_error() {
    let err = update_table_err_to_dynamo(StorageError::Internal("disk on fire".to_owned()), "t");
    assert!(matches!(err, DynamoDbError::InternalServerError(_)));
}

/// UpdateTable on a DELETING table: the measured sentence (2026-10-24),
/// byte for byte, and the other non-ACTIVE statuses keep theirs.
#[test]
fn a_deleting_table_has_its_own_sentence() {
    let err = update_table_err_to_dynamo(StorageError::TableBeingDeleted("t".to_owned()), "t");
    match err {
        DynamoDbError::ResourceInUseException(msg) => assert_eq!(
            msg,
            "Attempt to change a resource which is still in use: Table is being deleted: t"
        ),
        other => panic!("expected ResourceInUseException, got {other:?}"),
    }
    let err = update_table_err_to_dynamo(StorageError::TableNotActive("t".to_owned()), "t");
    match err {
        DynamoDbError::ResourceInUseException(msg) => {
            assert_eq!(msg, "Table t is not in ACTIVE state");
        }
        other => panic!("expected ResourceInUseException, got {other:?}"),
    }
}

/// Measured 2026-10-24: a `StreamSpecification` object without `StreamEnabled`
/// gets the null-member sentence. A member that is not an object (a string, a
/// number, an array) is not that case: it is left to deserialisation, which
/// refuses it as a `SerializationException`, as before the member check.
#[test]
fn a_stream_specification_that_is_not_an_object_is_a_serialization_error() {
    use crate::nested_enums::EnumFaults;
    let null_member = "1 validation error detected: Value null at 'streamSpecification.streamEnabled' failed to satisfy constraint: Member must not be null";
    for spec in [
        serde_json::json!({}),
        serde_json::json!({"StreamViewType": "KEYS_ONLY"}),
        serde_json::json!({"StreamEnabled": null}),
    ] {
        let mut body = serde_json::json!({"TableName": "t", "StreamSpecification": spec});
        match EnumFaults::update_table(&mut body).and_then(|faults| faults.check()) {
            Err(DynamoDbError::ValidationException(m)) => assert_eq!(m, null_member),
            other => panic!("{other:?}"),
        }
    }
    for spec in [
        serde_json::json!("x"),
        serde_json::json!(1),
        serde_json::json!([]),
        serde_json::json!(true),
    ] {
        let mut body = serde_json::json!({"TableName": "t", "StreamSpecification": spec});
        EnumFaults::update_table(&mut body)
            .and_then(|faults| faults.check())
            .expect("not the member check's case");
        let err = serde_json::from_value::<UpdateTableInput>(body)
            .map_err(crate::deserialize_error)
            .expect_err("a non-object specification does not deserialise");
        assert!(
            matches!(err, DynamoDbError::SerializationException(_)),
            "{err:?}"
        );
    }
    let mut body = serde_json::json!({"TableName": "t", "StreamSpecification": null});
    EnumFaults::update_table(&mut body)
        .and_then(|faults| faults.check())
        .expect("an absent member");
}

/// A table that is not ACTIVE, and an index `Create` naming an index the
/// table holds, get the backend's answers ahead of the provisioned-capacity
/// maxima. On 2026-11-27 the service answered `ResourceInUseException` on
/// CREATING, DELETING and UPDATING tables. An UPDATING table is inside the
/// window of an earlier change. There the backend refuses a capacity change
/// with the sentence that the service gave (measured 2026-11-13 to
/// 2026-11-17), and an index `Create` gets the service's index sentence
/// (measured 2026-11-17 and 2026-12-07 while the table's throughput was
/// updating). Beside a table `ProvisionedThroughput` or `BillingMode`, an
/// index `Create` keeps the IOPS sentence. The service's answer to that
/// request is not measured.
#[test]
fn a_table_that_is_not_active_and_a_taken_index_name_come_ahead_of_the_maxima() {
    use extenddb_core::types::{
        BillingMode, GsiDescription, LsiDescription, Projection, ProjectionType, TableDescription,
        TableStatus,
    };
    let projection = || Projection {
        projection_type: ProjectionType::All,
        non_key_attributes: None,
    };
    let existing = |status| TableDescription {
        table_status: status,
        global_secondary_indexes: Some(vec![GsiDescription {
            index_name: "g".to_owned(),
            key_schema: Vec::new(),
            projection: projection(),
            index_status: "ACTIVE".to_owned(),
            provisioned_throughput: None,
            index_size_bytes: 0,
            item_count: 0,
            index_arn: String::new(),
            warm_throughput: None,
            warm_throughput_record: None,
        }]),
        local_secondary_indexes: Some(vec![LsiDescription {
            index_name: "l".to_owned(),
            key_schema: Vec::new(),
            projection: projection(),
            index_size_bytes: 0,
            item_count: 0,
            index_arn: String::new(),
        }]),
        ..TableDescription::default()
    };
    let creating = |name: &str| -> UpdateTableInput {
        serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": [{ "Create": {
                "IndexName": name,
                "KeySchema": [{ "AttributeName": "x", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" },
                "ProvisionedThroughput": { "ReadCapacityUnits": 1, "WriteCapacityUnits": 1 },
            }}],
        }))
        .unwrap()
    };
    let raising: UpdateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "t",
        "ProvisionedThroughput": { "ReadCapacityUnits": 20, "WriteCapacityUnits": 20 },
    }))
    .unwrap();
    let mut raising_and_creating = creating("new");
    raising_and_creating.provisioned_throughput = raising.provisioned_throughput.clone();
    let mut on_demand_and_creating = creating("new");
    on_demand_and_creating.billing_mode = Some(BillingMode::PayPerRequest);
    let in_use = Some((
        "ResourceInUseException",
        "Attempt to change a resource which is still in use: Table is being created: t",
    ));
    let being_deleted = Some((
        "ResourceInUseException",
        "Attempt to change a resource which is still in use: Table is being deleted: t",
    ));
    let iops = Some((
        "ResourceInUseException",
        "Attempt to change a resource which is still in use: Table IOPS are currently being \
         updated. Table: t",
    ));
    let taken = Some((
        "ValidationException",
        "Attempting to create an index which already exists",
    ));
    let index_in_use = Some((
        "ResourceInUseException",
        "Attempt to change a resource which is still in use: Can't create or delete indexes \
         while table IOPS are being updated. Table: t",
    ));
    for (status, input, want) in [
        (TableStatus::Creating, creating("new"), in_use),
        (TableStatus::Deleting, creating("new"), being_deleted),
        (TableStatus::Updating, raising, iops),
        (TableStatus::Updating, creating("new"), index_in_use),
        (TableStatus::Updating, raising_and_creating, iops),
        (TableStatus::Updating, on_demand_and_creating, iops),
        (TableStatus::Active, creating("g"), taken),
        (TableStatus::Active, creating("l"), taken),
        (TableStatus::Active, creating("new"), None),
    ] {
        let got = refuse_ahead_of_the_maxima(&input, &existing(status)).err();
        let got = got.as_ref().map(|e| (e.error_type(), e.message()));
        assert_eq!(got, want, "{status:?} {input:?}");
    }
    // A CREATING restore target keeps the store's sentence (#2157).
    let mut restoring = existing(TableStatus::Creating);
    restoring.restore_summary = Some(extenddb_core::types::RestoreSummary {
        source_backup_arn: None,
        source_table_arn: None,
        restore_date_time: 0.0,
        restore_in_progress: true,
    });
    let got = refuse_ahead_of_the_maxima(&creating("new"), &restoring).err();
    assert_eq!(
        got.as_ref().map(|e| (e.error_type(), e.message())),
        Some(("ResourceInUseException", "Table t is not in ACTIVE state"))
    );
}

/// A deleted GSI is listed `DELETING` in its place, with the members the
/// service gives it (measured in us-east-1 on 2026-12-18), also when the
/// store's answer has no `GlobalSecondaryIndexes` member. Its
/// `ProvisionedThroughput` has the two units of the index, with
/// `NumberOfDecreasesToday` 0 and no change times.
#[test]
fn a_deleted_gsi_is_listed_deleting_in_its_place() {
    use extenddb_core::types::{
        GsiDescription, Projection, ProjectionType, ProvisionedThroughputDescription,
    };
    let gsi = |name: &str| GsiDescription {
        index_name: name.to_owned(),
        key_schema: Vec::new(),
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        index_status: "ACTIVE".to_owned(),
        provisioned_throughput: None,
        index_size_bytes: 0,
        item_count: 0,
        index_arn: format!("arn/{name}"),
        warm_throughput: None,
        warm_throughput_record: None,
    };
    // An index whose throughput was raised and then lowered to 1 and 1.
    let changed = GsiDescription {
        provisioned_throughput: Some(ProvisionedThroughputDescription {
            read_capacity_units: 1,
            write_capacity_units: 1,
            number_of_decreases_today: 1,
            last_increase_date_time: Some(1.0),
            last_decrease_date_time: Some(2.0),
        }),
        ..gsi("a")
    };
    let deleting = |name: &str, units: i64| {
        serde_json::json!({"IndexName": name, "IndexStatus": "DELETING", "IndexSizeBytes": 0,
                           "ItemCount": 0, "IndexArn": format!("arn/{name}"),
                           "ProvisionedThroughput": {"ReadCapacityUnits": units,
                                                     "WriteCapacityUnits": units,
                                                     "NumberOfDecreasesToday": 0}})
    };
    let listed = |names: &[&str]| -> Vec<serde_json::Value> {
        names
            .iter()
            .map(|n| serde_json::to_value(gsi(n)).unwrap())
            .collect()
    };
    for (before, deleted, answer, want) in [
        (vec![gsi("a")], "a", None, vec![deleting("a", 0)]),
        (
            vec![gsi("a"), gsi("b")],
            "b",
            Some(listed(&["a"])),
            [listed(&["a"]), vec![deleting("b", 0)]].concat(),
        ),
        (
            vec![gsi("a"), gsi("b"), gsi("c")],
            "b",
            Some(listed(&["a", "c"])),
            [listed(&["a"]), vec![deleting("b", 0)], listed(&["c"])].concat(),
        ),
        (vec![changed], "a", None, vec![deleting("a", 1)]),
    ] {
        let mut out = serde_json::json!({"TableDescription": {"TableName": "t"}});
        if let Some(answer) = answer {
            out["TableDescription"]["GlobalSecondaryIndexes"] = answer.into();
        }
        list_deleting_indexes(&mut out, &before, &[deleted.to_owned()]);
        assert_eq!(
            out["TableDescription"]["GlobalSecondaryIndexes"],
            serde_json::json!(want),
            "{before:?}"
        );
    }
}
