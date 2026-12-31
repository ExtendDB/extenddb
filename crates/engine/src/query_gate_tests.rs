// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests for the split of the key condition type check in [`handle_query`]:
//! the classifier checks the values of legacy `KeyConditions` and of a
//! multi-attribute key schema, and `validate_key_condition_types` checks the
//! others after the Select check. The multi-attribute row fails when the
//! classifier stops checking a multi-attribute key schema. The legacy row pins
//! only that legacy values are type-checked: with the legacy term of the split
//! dropped, `validate_key_condition_types` answers the same text. The expected
//! answers were measured on the service in us-east-1 on 2026-11-11, the
//! multi-attribute ones on a GSI.

use std::sync::Arc;

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    AttributeDefinition, KeySchemaElement, KeyType, ScalarAttributeType, TableKeyInfo,
    VECTOR_INDEX_QUERY_NOT_SUPPORTED,
};
use extenddb_storage_sqlite::SqliteEngine;

use super::handle_query;
use crate::query_key_values::KEY_CONDITION_TYPE_MISMATCH;
use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext};

/// A context whose authorization snapshot holds table `kvt` with `key_schema`
/// and `definitions`, so the request reads no catalog. Every request here is
/// refused before a row is read, so the store stays empty. The key schema is
/// the one the query reads, so a multi-attribute one stands for a GSI's.
async fn context(
    key_schema: &[(&str, KeyType)],
    definitions: &[(&str, ScalarAttributeType)],
) -> OperationContext {
    let storage = SqliteEngine::new(":memory:", 1, "us-east-1", 409_600)
        .await
        .expect("an in-memory database opens");
    let key_schema: Vec<KeySchemaElement> = key_schema
        .iter()
        .map(|(name, key_type)| KeySchemaElement {
            attribute_name: (*name).to_owned(),
            key_type: *key_type,
        })
        .collect();
    let info = TableKeyInfo {
        table_name: "kvt".to_owned(),
        account_id: "000000000000".to_owned(),
        table_id: "kvt-id".to_owned(),
        key_schema: key_schema.clone(),
        base_key_schema: key_schema,
        attribute_definitions: definitions
            .iter()
            .map(|(name, attribute_type)| AttributeDefinition {
                attribute_name: (*name).to_owned(),
                attribute_type: *attribute_type,
            })
            .collect(),
        has_lsi: false,
        global_secondary_indexes: Vec::new(),
        local_secondary_indexes: Vec::new(),
        stream_specification: None,
        vector_indexes: Vec::new(),
        creation_date_time: 0.0,
    };
    let mut authorized_key_info = AuthorizedKeyInfo::new();
    authorized_key_info.insert("kvt".to_owned(), Some(info));
    OperationContext {
        storage: Arc::new(storage),
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from("000000000000"),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info,
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

/// The `ValidationException` text `body` answers.
async fn refusal(ctx: &OperationContext, body: Value) -> String {
    match handle_query(body, ctx).await {
        Err(DynamoDbError::ValidationException(msg)) => msg,
        Err(other) => panic!("unexpected error {other:?}"),
        Ok(_) => panic!("the request was accepted"),
    }
}

#[tokio::test]
async fn legacy_key_conditions_value_of_another_type_is_refused() {
    // `KeyConditions` with `{"N": "5"}` for the S partition key.
    let ctx = context(
        &[("pk", KeyType::Hash), ("sk", KeyType::Range)],
        &[
            ("pk", ScalarAttributeType::S),
            ("sk", ScalarAttributeType::S),
        ],
    )
    .await;
    let body = json!({
        "TableName": "kvt",
        "KeyConditions": {
            "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "5"}]},
        },
    });
    assert_eq!(refusal(&ctx, body).await, KEY_CONDITION_TYPE_MISMATCH);
}

#[tokio::test]
async fn multi_attribute_value_of_another_type_is_refused_before_the_non_key_rule() {
    // HASH `h1` (S) and `h2` (N), RANGE `r` (S): an S value for `h2` beside a
    // clause on the non-key attribute `z` answers the type, and with an N
    // value the clause on `z` answers the missing RANGE attribute.
    let ctx = context(
        &[
            ("h1", KeyType::Hash),
            ("h2", KeyType::Hash),
            ("r", KeyType::Range),
        ],
        &[
            ("h1", ScalarAttributeType::S),
            ("h2", ScalarAttributeType::N),
            ("r", ScalarAttributeType::S),
        ],
    )
    .await;
    let query = |h2: Value| {
        json!({
            "TableName": "kvt",
            "KeyConditionExpression": "h1 = :a AND h2 = :b AND z = :c",
            "ExpressionAttributeValues": {":a": {"S": "x"}, ":b": h2, ":c": {"S": "x"}},
        })
    };
    assert_eq!(
        refusal(&ctx, query(json!({"S": "1"}))).await,
        KEY_CONDITION_TYPE_MISMATCH
    );
    assert_eq!(
        refusal(&ctx, query(json!({"N": "1"}))).await,
        "Query condition missed key schema element: r"
    );
}

const SELECT_PROJECTION: &str = "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get only the Count";
const SELECT_NEEDS_INDEX: &str = "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName";

#[tokio::test]
async fn select_faults_come_before_every_key_condition_fault() {
    // The service reports a Select fault ahead of a missing key schema element,
    // a missing HASH equality and a wrong-typed value, for KeyConditionExpression
    // and legacy KeyConditions alike (measured 2026-12-18, us-east-1, each row twice).
    let table = context(
        &[("pk", KeyType::Hash), ("sk", KeyType::Range)],
        &[
            ("pk", ScalarAttributeType::S),
            ("sk", ScalarAttributeType::S),
        ],
    )
    .await;
    let multi = context(
        &[("g1", KeyType::Hash), ("g2", KeyType::Hash)],
        &[
            ("g1", ScalarAttributeType::S),
            ("g2", ScalarAttributeType::S),
        ],
    )
    .await;
    let kce = |expr: &str, select: Value, extra: Value| {
        let mut body = json!({
            "TableName": "kvt",
            "KeyConditionExpression": expr,
            "ExpressionAttributeValues": {},
        });
        for (name, value) in [(":x", json!({"S": "a"})), (":n", json!({"N": "1"}))] {
            if expr.contains(name) {
                body["ExpressionAttributeValues"][name] = value;
            }
        }
        body.as_object_mut().unwrap().extend(
            [("Select".to_owned(), select)]
                .into_iter()
                .chain(extra.as_object().unwrap().clone()),
        );
        body
    };
    let count = || json!("COUNT");
    let proj = || json!({"ProjectionExpression": "a"});
    for expr in ["sk = :x", "zz = :x", "sk = :n", "pk = :n"] {
        assert_eq!(
            refusal(&table, kce(expr, count(), proj())).await,
            SELECT_PROJECTION,
            "{expr}"
        );
        assert_eq!(
            refusal(
                &table,
                kce(expr, json!("ALL_PROJECTED_ATTRIBUTES"), json!({}))
            )
            .await,
            SELECT_NEEDS_INDEX,
            "{expr}"
        );
    }
    for expr in [
        "g1 = :x",
        "zz = :x",
        "g1 = :n AND g2 = :n",
        "g1 = :x AND zz = :x",
    ] {
        assert_eq!(
            refusal(&multi, kce(expr, count(), proj())).await,
            SELECT_PROJECTION,
            "{expr}"
        );
    }
    // A syntax fault in the expression is reported ahead of a Select fault
    // (measured 2026-12-18, two sends each).
    assert_eq!(
        refusal(&table, kce("pk = :x AND", count(), proj())).await,
        "Invalid KeyConditionExpression: Syntax error; token: \"<EOF>\", near: \"AND\""
    );
    let faults = [
        (
            json!({"Select": "ALL_PROJECTED_ATTRIBUTES"}),
            SELECT_NEEDS_INDEX,
        ),
        (
            json!({"Select": "COUNT", "ProjectionExpression": "a"}),
            SELECT_PROJECTION,
        ),
        (
            json!({"Select": "SPECIFIC_ATTRIBUTES"}),
            "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES",
        ),
    ];
    for (attr, kind) in [("sk", "S"), ("zz", "S"), ("pk", "N")] {
        for (fault, want) in &faults {
            let mut body = json!({
                "TableName": "kvt",
                "KeyConditions": {attr: {"ComparisonOperator": "EQ", "AttributeValueList": [{kind: "1"}]}},
            });
            body.as_object_mut()
                .unwrap()
                .extend(fault.as_object().unwrap().clone());
            assert_eq!(refusal(&table, body).await, *want, "{attr} {fault}");
        }
    }
}

const EITHER: &str = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.";
const EMPTY_CONDITIONS: &str = "Conditions must be at least length 1";
const THREE_CLAUSES: &str = "The number of query conditions (3) exceeds the number of key attributes defined in the schema (2)";

#[tokio::test]
async fn an_absent_or_empty_key_condition_is_refused_before_a_select_fault() {
    // Measured 2026-12-18, us-east-1, two sends each.
    let ctx = context(
        &[("pk", KeyType::Hash), ("sk", KeyType::Range)],
        &[
            ("pk", ScalarAttributeType::S),
            ("sk", ScalarAttributeType::S),
        ],
    )
    .await;
    let faults = [
        json!({"Select": "COUNT", "ProjectionExpression": "a"}),
        json!({"Select": "ALL_PROJECTED_ATTRIBUTES"}),
        json!({"Select": "SPECIFIC_ATTRIBUTES"}),
        json!({}),
    ];
    for fault in faults {
        let mut none = json!({"TableName": "kvt"});
        let mut empty = json!({"TableName": "kvt", "KeyConditions": {}});
        for body in [&mut none, &mut empty] {
            body.as_object_mut()
                .unwrap()
                .extend(fault.as_object().unwrap().clone());
        }
        assert_eq!(refusal(&ctx, none).await, EITHER, "{fault}");
        assert_eq!(refusal(&ctx, empty).await, EMPTY_CONDITIONS, "{fault}");
    }
}

#[tokio::test]
async fn too_many_clauses_are_refused_after_a_select_fault() {
    let ctx = context(
        &[("pk", KeyType::Hash), ("sk", KeyType::Range)],
        &[
            ("pk", ScalarAttributeType::S),
            ("sk", ScalarAttributeType::S),
        ],
    )
    .await;
    let eq = |kind: &str| json!({"ComparisonOperator": "EQ", "AttributeValueList": [{kind: "1"}]});
    let legacy = json!({
        "TableName": "kvt",
        "KeyConditions": {"pk": eq("S"), "sk": eq("S"), "zz": eq("S")},
        "Select": "ALL_PROJECTED_ATTRIBUTES",
    });
    assert_eq!(refusal(&ctx, legacy.clone()).await, SELECT_NEEDS_INDEX);
    let mut plain = legacy;
    plain.as_object_mut().unwrap().remove("Select");
    assert_eq!(refusal(&ctx, plain).await, THREE_CLAUSES);
    let expression = json!({
        "TableName": "kvt",
        "KeyConditionExpression": "pk = :x AND sk = :x AND zz = :x",
        "ExpressionAttributeValues": {":x": {"S": "a"}},
        "Select": "COUNT",
        "ProjectionExpression": "a",
    });
    assert_eq!(refusal(&ctx, expression).await, SELECT_PROJECTION);
}

#[tokio::test]
async fn a_select_fault_on_an_index_query_comes_before_a_key_condition_fault() {
    let dir = tempfile::TempDir::new().unwrap();
    let ctx = crate::test_context::catalog_context(&dir).await;
    crate::handle_create_table(
        json!({
            "TableName": "tbl",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "h", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "VectorIndexes": [{
                "IndexName": "vix",
                "Dimensions": 4,
                "DistanceFunction": "COSINE",
                "VectorAttribute": {"AttributeName": "emb"},
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
        &ctx,
    )
    .await
    .expect("CreateTable");
    let query = |index: &str, expr: &str, fault: bool| {
        let mut body = json!({
            "TableName": "tbl",
            "IndexName": index,
            "KeyConditionExpression": expr,
            "ExpressionAttributeValues": {":x": {"S": "a"}},
        });
        if fault {
            body["Select"] = json!("COUNT");
            body["ProjectionExpression"] = json!("a");
        }
        body
    };
    // Wait until the indexes serve reads: the vector index answers its own
    // refusal, the GSI a key schema fault on `zz`.
    let ready = || async {
        let gsi = refusal(&ctx, query("gsi1", "zz = :x", false)).await;
        let vector = refusal(&ctx, query("vix", "h = :x", false)).await;
        gsi.starts_with("Query condition missed") && vector == VECTOR_INDEX_QUERY_NOT_SUPPORTED
    };
    let mut served = false;
    for _ in 0..200 {
        if ready().await {
            served = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(served, "the indexes never served reads");
    assert_eq!(
        refusal(&ctx, query("gsi1", "zz = :x", true)).await,
        SELECT_PROJECTION
    );
    assert_eq!(
        refusal(&ctx, query("gsi1", "h = :x AND zz = :x", true)).await,
        SELECT_PROJECTION
    );
    // On a vector index the Select checks and an empty KeyConditions are
    // refused ahead of the vector index refusal (measured 2026-12-23, two
    // sends each).
    for expr in ["pk = :x", "zz = :x"] {
        assert_eq!(
            refusal(&ctx, query("vix", expr, true)).await,
            SELECT_PROJECTION,
            "{expr}"
        );
    }
    let mut specific = query("vix", "pk = :x", false);
    specific["Select"] = json!("SPECIFIC_ATTRIBUTES");
    assert_eq!(
        refusal(&ctx, specific).await,
        "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"
    );
    let legacy = |conditions: Value, fault: bool| {
        let mut body = json!({"TableName": "tbl", "IndexName": "vix", "KeyConditions": conditions});
        if fault {
            body["Select"] = json!("COUNT");
            body["ProjectionExpression"] = json!("a");
        }
        body
    };
    let eq = json!({"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}});
    assert_eq!(refusal(&ctx, legacy(eq, true)).await, SELECT_PROJECTION);
    for fault in [false, true] {
        assert_eq!(
            refusal(&ctx, legacy(json!({}), fault)).await,
            EMPTY_CONDITIONS,
            "{fault}"
        );
    }
    let mut all = query("vix", "pk = :x", false);
    all["Select"] = json!("ALL_ATTRIBUTES");
    assert_eq!(refusal(&ctx, all).await, VECTOR_INDEX_QUERY_NOT_SUPPORTED);
}

#[tokio::test]
async fn a_select_fault_comes_before_a_range_shape_fault_on_a_multi_attribute_key_schema() {
    // HASH `m1, m2` and RANGE `m3, m4` of a GSI: an inequality on both RANGE
    // attributes is a shape fault, and the Select text is answered ahead of
    // it (measured 2026-12-23, two sends each). The shape fault's own text
    // is #2293.
    let ctx = context(
        &[
            ("m1", KeyType::Hash),
            ("m2", KeyType::Hash),
            ("m3", KeyType::Range),
            ("m4", KeyType::Range),
        ],
        &[
            ("m1", ScalarAttributeType::S),
            ("m2", ScalarAttributeType::S),
            ("m3", ScalarAttributeType::S),
            ("m4", ScalarAttributeType::S),
        ],
    )
    .await;
    let mut body = json!({
        "TableName": "kvt",
        "KeyConditionExpression": "m1 = :x AND m2 = :x AND m3 > :x AND m4 > :x",
        "ExpressionAttributeValues": {":x": {"S": "a"}},
    });
    assert_ne!(refusal(&ctx, body.clone()).await, SELECT_PROJECTION);
    body["Select"] = json!("COUNT");
    body["ProjectionExpression"] = json!("a");
    assert_eq!(refusal(&ctx, body).await, SELECT_PROJECTION);
}

#[tokio::test]
async fn select_faults_come_before_the_table_and_index_lookups() {
    // The service answers an absent key condition, then a Select fault,
    // ahead of a missing table, a missing index and a ConsistentRead on a
    // GSI (measured 2026-12-25, us-east-1, two sends each).
    let dir = tempfile::TempDir::new().unwrap();
    let ctx = crate::test_context::catalog_context(&dir).await;
    crate::handle_create_table(
        json!({
            "TableName": "tbl",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "h", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }),
        &ctx,
    )
    .await
    .expect("CreateTable");
    let consistent = json!({
        "TableName": "tbl",
        "IndexName": "gsi1",
        "KeyConditionExpression": "h = :x",
        "ExpressionAttributeValues": {":x": {"S": "a"}},
        "ConsistentRead": true,
    });
    let mut served = false;
    // Up to 20 s: a loaded host builds the index slowly.
    for _ in 0..800 {
        if refusal(&ctx, consistent.clone()).await
            == "Consistent reads are not supported on global secondary indexes"
        {
            served = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    assert!(served, "the GSI never served reads");
    let projection_beside = |what: &str| {
        format!(
            "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get {what}"
        )
    };
    let faults = [
        (
            json!({"Select": "COUNT", "ProjectionExpression": "a"}),
            projection_beside("only the Count"),
        ),
        (
            json!({"Select": "ALL_ATTRIBUTES", "ProjectionExpression": "a"}),
            projection_beside("ALL_ATTRIBUTES"),
        ),
        (
            json!({"Select": "ALL_PROJECTED_ATTRIBUTES", "ProjectionExpression": "a"}),
            projection_beside("ALL_PROJECTED_ATTRIBUTES"),
        ),
        (
            json!({"Select": "SPECIFIC_ATTRIBUTES"}),
            "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES".to_owned(),
        ),
    ];
    let with = |base: &Value, extra: &Value| {
        let mut body = base.clone();
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        body
    };
    let absent_table = json!({
        "TableName": "nope",
        "KeyConditionExpression": "pk = :x",
        "ExpressionAttributeValues": {":x": {"S": "a"}},
    });
    let absent_index = with(
        &absent_table,
        &json!({"TableName": "tbl", "IndexName": "nope-idx"}),
    );
    let shape_on_absent_table = with(&absent_table, &json!({"KeyConditionExpression": "pk > :x"}));
    let legacy_on_absent_table = json!({
        "TableName": "nope",
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}},
    });
    for (fault, want) in &faults {
        for base in [
            &absent_table,
            &absent_index,
            &consistent,
            &shape_on_absent_table,
            &legacy_on_absent_table,
        ] {
            let body = with(base, fault);
            assert_eq!(refusal(&ctx, body.clone()).await, *want, "{body}");
        }
        let body = with(&json!({"TableName": "nope"}), fault);
        assert_eq!(refusal(&ctx, body.clone()).await, EITHER, "{body}");
    }
    // An absent or empty key condition, with no other fault, ahead of each
    // lookup.
    for base in [
        json!({"TableName": "nope"}),
        json!({"TableName": "tbl", "IndexName": "nope-idx"}),
        json!({"TableName": "tbl", "IndexName": "gsi1", "ConsistentRead": true}),
    ] {
        assert_eq!(refusal(&ctx, base.clone()).await, EITHER, "{base}");
        let empty = with(&base, &json!({"KeyConditions": {}}));
        assert_eq!(
            refusal(&ctx, empty.clone()).await,
            EMPTY_CONDITIONS,
            "{empty}"
        );
    }
    // The bases with an IndexName cannot carry this fault.
    for base in [
        &absent_table,
        &shape_on_absent_table,
        &legacy_on_absent_table,
    ] {
        let body = with(base, &json!({"Select": "ALL_PROJECTED_ATTRIBUTES"}));
        assert_eq!(
            refusal(&ctx, body.clone()).await,
            "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName",
            "{body}"
        );
    }
    // A table name of a bad length comes ahead of all of these (measured
    // 2026-12-31, us-east-1, two sends each).
    let long = "a".repeat(300);
    let longer = "a".repeat(1025);
    let names = [
        ("", "1 validation error detected: Value at 'TableName' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned()),
        ("ab", "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3".to_owned()),
        (long.as_str(), format!("1 validation error detected: Value '{long}' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255")),
        (longer.as_str(), "1 validation error detected: Value at 'TableName' failed to satisfy constraint: Member must have length less than or equal to 1024".to_owned()),
    ];
    for (name, want) in &names {
        for extra in [faults[0].0.clone(), json!({}), json!({"KeyConditions": {}})] {
            let base = if extra.get("KeyConditions").is_some() {
                json!({"TableName": name})
            } else {
                with(&absent_table, &json!({"TableName": name}))
            };
            for body in [
                with(&base, &extra),
                with(&json!({"TableName": name}), &extra),
            ] {
                assert_eq!(refusal(&ctx, body.clone()).await, *want, "{body}");
            }
        }
    }
}

#[tokio::test]
async fn the_table_name_check_reads_the_configured_length_limits() {
    // A deployment's limits decide which names the check refuses; the texts
    // stay the service's.
    let mut ctx = context(&[("pk", KeyType::Hash)], &[("pk", ScalarAttributeType::S)]).await;
    ctx.limits = Arc::new(LimitsConfig {
        min_table_name_length: 1,
        max_table_name_length: 5,
        ..LimitsConfig::default()
    });
    let body = |name: &str| {
        json!({
            "TableName": name,
            "KeyConditionExpression": "pk = :x",
            "ExpressionAttributeValues": {":x": {"S": "a"}},
            "Select": "COUNT",
            "ProjectionExpression": "a",
        })
    };
    assert_eq!(refusal(&ctx, body("ab")).await, SELECT_PROJECTION);
    assert_eq!(
        refusal(&ctx, body("abcdef")).await,
        "1 validation error detected: Value 'abcdef' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"
    );
}
