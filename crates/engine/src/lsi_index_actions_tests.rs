// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A GSI `Delete` or `Update` naming a local secondary index, against the
//! SQLite backend in process, and the refusal's order against a table that is
//! not ACTIVE and a GSI that is CREATING. The expected answers are Amazon
//! DynamoDB's, measured in us-east-1 on 2026-12-28.

use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{ONLINE_INDEX_LIMIT, TableDescription, UpdateTableInput};
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use super::{refuse_actions_on_local_indexes, refuse_by_table_state};
use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext, dispatch};

const TABLE: &str = "lsi-actions";
const SERVER: &str = "127.0.0.1:8000";
const DELETE_REFUSED: &str = "Cannot delete an index that is not a GlobalSecondaryIndex: LsiOne";
const UPDATE_REFUSED: &str = "Cannot update an index that is not a GlobalSecondaryIndex: LsiOne";

async fn context() -> OperationContext {
    context_with_delay("0").await
}

/// A context whose `control_plane_delay_seconds` is `delay`: a created table
/// stays CREATING that long.
async fn context_with_delay(delay: &str) -> OperationContext {
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 1,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(
        &config,
        "us-east-1",
        ServerComponentsOptions::default(),
    )
    .await
    .expect("an in-memory catalog opens");
    let settings = components.catalog_store;
    settings
        .set_setting("control_plane_delay_seconds", delay)
        .await
        .expect("the delay is set");
    let account_id = settings
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    OperationContext {
        storage: components.engine,
        backup: Arc::new(BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(account_id),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: AuthorizedKeyInfo::new(),
        auth_cache: extenddb_auth::AuthCacheRegistry::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

async fn call(
    ctx: &OperationContext,
    operation: &str,
    body: Value,
) -> Result<Value, DynamoDbError> {
    dispatch(operation, body, ctx, SERVER)
        .await
        .map(|result| result.body)
}

/// The table the measurements used: `pk` and `sk`, the LSI `LsiOne` on
/// `lsiSk`, the GSI `GsiOne` on `gpk`, PAY_PER_REQUEST, three items.
async fn table(ctx: &OperationContext) {
    let keys_only = json!({"ProjectionType": "KEYS_ONLY"});
    call(
        ctx,
        "CreateTable",
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "lsiSk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"},
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "LsiOne",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsiSk", "KeyType": "RANGE"},
                ],
                "Projection": keys_only,
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "GsiOne",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": keys_only,
            }],
            "BillingMode": "PAY_PER_REQUEST",
        }),
    )
    .await
    .expect("CreateTable");
    for i in 0..3 {
        call(
            ctx,
            "PutItem",
            json!({"TableName": TABLE, "Item": {
                "pk": {"S": "p"},
                "sk": {"S": format!("s{i}")},
                "lsiSk": {"S": format!("l{}", 2 - i)},
                "gpk": {"S": format!("g{i}")},
            }}),
        )
        .await
        .expect("PutItem");
    }
}

/// The parts of the description a refused request must leave as they were.
async fn kept(ctx: &OperationContext) -> Value {
    let t = call(ctx, "DescribeTable", json!({"TableName": TABLE}))
        .await
        .expect("DescribeTable")["Table"]
        .clone();
    json!({
        "AttributeDefinitions": t["AttributeDefinitions"],
        "LocalSecondaryIndexes": t["LocalSecondaryIndexes"]
            .as_array()
            .map(|l| l.iter().map(|i| i["IndexName"].clone()).collect::<Vec<_>>()),
        "GlobalSecondaryIndexes": t["GlobalSecondaryIndexes"]
            .as_array()
            .map(|l| l.iter().map(|i| i["IndexName"].clone()).collect::<Vec<_>>()),
        "OnDemandThroughput": t["OnDemandThroughput"],
        "StreamSpecification": t["StreamSpecification"],
    })
}

/// The `sk` values a Query of `LsiOne` returns, in the index's order.
async fn through_the_lsi(ctx: &OperationContext) -> Vec<Value> {
    let out = call(
        ctx,
        "Query",
        json!({
            "TableName": TABLE,
            "IndexName": "LsiOne",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "p"}},
        }),
    )
    .await
    .expect("a Query of the LSI");
    out["Items"]
        .as_array()
        .expect("Items")
        .iter()
        .map(|i| i["sk"]["S"].clone())
        .collect()
}

fn updates(members: Value) -> Value {
    let mut body = json!({"TableName": TABLE});
    for (k, v) in members.as_object().expect("members") {
        body[k] = v.clone();
    }
    body
}

fn validation(result: Result<Value, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected a ValidationException, got {other:?}"),
    }
}

const ON_DEMAND: &str = r#"{"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 100}"#;

fn on_demand() -> Value {
    serde_json::from_str(ON_DEMAND).expect("json")
}

#[tokio::test]
async fn a_delete_or_update_of_an_lsi_is_refused_and_changes_nothing() {
    let ctx = context().await;
    table(&ctx).await;
    let before = kept(&ctx).await;
    let lsi_order = through_the_lsi(&ctx).await;
    assert_eq!(lsi_order, vec![json!("s2"), json!("s1"), json!("s0")]);
    let rows = [
        (
            json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "LsiOne"}}]}),
            DELETE_REFUSED,
        ),
        (
            json!({
                "OnDemandThroughput": on_demand(),
                "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "LsiOne"}}],
            }),
            DELETE_REFUSED,
        ),
        (
            json!({
                "BillingMode": "PAY_PER_REQUEST",
                "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "LsiOne"}}],
            }),
            DELETE_REFUSED,
        ),
        (
            json!({"GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "LsiOne", "OnDemandThroughput": on_demand()}},
            ]}),
            UPDATE_REFUSED,
        ),
        (
            json!({"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "LsiOne"}}]}),
            UPDATE_REFUSED,
        ),
        (
            json!({"GlobalSecondaryIndexUpdates": [{"Update": {
                "IndexName": "LsiOne",
                "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
            }}]}),
            UPDATE_REFUSED,
        ),
    ];
    for (members, expected) in rows {
        let answer = validation(call(&ctx, "UpdateTable", updates(members.clone())).await);
        assert_eq!(answer, expected, "{members}");
        assert_eq!(kept(&ctx).await, before, "{members}");
        assert_eq!(through_the_lsi(&ctx).await, lsi_order, "{members}");
    }
}

#[tokio::test]
async fn a_create_named_like_an_lsi_is_refused_and_changes_nothing() {
    let ctx = context().await;
    table(&ctx).await;
    let before = kept(&ctx).await;
    let answer = validation(
        call(
            &ctx,
            "UpdateTable",
            updates(json!({
                "AttributeDefinitions": [{"AttributeName": "gpk", "AttributeType": "S"}],
                "GlobalSecondaryIndexUpdates": [{"Create": {
                    "IndexName": "LsiOne",
                    "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "KEYS_ONLY"},
                }}],
            })),
        )
        .await,
    );
    assert_eq!(answer, "Attempting to create an index which already exists");
    assert_eq!(kept(&ctx).await, before);
}

/// The rules the service answers ahead of the LSI refusal and that this
/// server makes before the table is read or before this check.
#[tokio::test]
async fn the_earlier_rules_answer_ahead_of_the_lsi_refusal() {
    let ctx = context().await;
    table(&ctx).await;
    let before = kept(&ctx).await;
    let delete = json!({"Delete": {"IndexName": "LsiOne"}});
    let rows = [
        (
            json!({"GlobalSecondaryIndexUpdates": [delete, delete]}),
            "One or more parameter values were invalid: Only one global secondary index update \
             per index is allowed simultaneously. Index: LsiOne",
        ),
        (
            json!({"BillingMode": "PROVISIONED", "GlobalSecondaryIndexUpdates": [delete]}),
            "One or more parameter values were invalid: ProvisionedThroughput must be specified \
             when BillingMode is PROVISIONED",
        ),
        (
            json!({
                "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"},
                "GlobalSecondaryIndexUpdates": [delete],
            }),
            "One or more parameter values were invalid: You cannot create or delete index while \
             changing stream status",
        ),
        (
            json!({
                "StreamSpecification": {"StreamEnabled": true},
                "GlobalSecondaryIndexUpdates": [delete],
            }),
            "One or more parameter values were invalid: If stream is being enabled then \
             UpdateViewType is required",
        ),
    ];
    for (members, expected) in rows {
        let answer = validation(call(&ctx, "UpdateTable", updates(members.clone())).await);
        assert_eq!(answer, expected, "{members}");
        assert_eq!(kept(&ctx).await, before, "{members}");
    }
    let missing = call(
        &ctx,
        "UpdateTable",
        json!({"TableName": "no-such-table", "GlobalSecondaryIndexUpdates": [delete]}),
    )
    .await;
    assert!(
        matches!(missing, Err(DynamoDbError::ResourceNotFoundException(_))),
        "{missing:?}"
    );
}

#[tokio::test]
async fn a_delete_of_a_gsi_still_applies() {
    let ctx = context().await;
    table(&ctx).await;
    let out = call(
        &ctx,
        "UpdateTable",
        updates(json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "GsiOne"}}]})),
    )
    .await
    .expect("a Delete of a GSI is accepted");
    assert_eq!(
        out["TableDescription"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
        "DELETING"
    );
    let after = kept(&ctx).await;
    assert_eq!(after["GlobalSecondaryIndexes"], Value::Null);
    assert_eq!(after["LocalSecondaryIndexes"], json!(["LsiOne"]));
    assert_eq!(through_the_lsi(&ctx).await.len(), 3);
}

/// A description of the measured table at `status`, its GSI at `gsi_status`.
fn described(status: &str, gsi_status: &str) -> TableDescription {
    let lsis = json!([{
            "IndexName": "LsiOne",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "lsiSk", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "KEYS_ONLY"},
            "IndexSizeBytes": 0,
            "ItemCount": 0,
            "IndexArn": "arn:aws:dynamodb:us-east-1:000000000000:table/lsi-actions/index/LsiOne",
    }]);
    let gsis = json!([{
            "IndexName": "GsiTwo",
            "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"},
            "IndexStatus": gsi_status,
            "IndexSizeBytes": 0,
            "ItemCount": 0,
            "IndexArn": "arn:aws:dynamodb:us-east-1:000000000000:table/lsi-actions/index/GsiTwo",
    }]);
    TableDescription {
        table_name: TABLE.to_owned(),
        table_status: serde_json::from_value(json!(status)).expect("a status"),
        local_secondary_indexes: Some(serde_json::from_value(lsis).expect("an LSI")),
        global_secondary_indexes: Some(serde_json::from_value(gsis).expect("a GSI")),
        ..TableDescription::default()
    }
}

fn input(members: Value) -> UpdateTableInput {
    serde_json::from_value(updates(members)).expect("an UpdateTable input")
}

fn in_use(result: Result<(), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ResourceInUseException(m)) => m,
        other => panic!("expected a ResourceInUseException, got {other:?}"),
    }
}

fn limit(result: Result<(), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::LimitExceededException(m)) => m,
        other => panic!("expected a LimitExceededException, got {other:?}"),
    }
}

/// The table state refusals that the service answers ahead of the LSI texts,
/// measured on 2026-12-28, each twice.
#[test]
fn the_table_state_answers_ahead_of_the_lsi_refusal() {
    let delete =
        input(json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "LsiOne"}}]}));
    let update = input(json!({"GlobalSecondaryIndexUpdates": [
        {"Update": {"IndexName": "LsiOne", "OnDemandThroughput": on_demand()}},
    ]}));
    for request in [&delete, &update] {
        assert_eq!(
            in_use(refuse_by_table_state(
                request,
                &described("DELETING", "ACTIVE")
            )),
            format!(
                "Attempt to change a resource which is still in use: Table is being deleted: {TABLE}"
            )
        );
        // Measured right after CreateTable, the GSI CREATING too.
        assert_eq!(
            in_use(refuse_by_table_state(
                request,
                &described("CREATING", "CREATING")
            )),
            format!(
                "Attempt to change a resource which is still in use: Table is being created: {TABLE}"
            )
        );
        // A restore target gets the engine's answer for one (not measured
        // beside an LSI action).
        let mut target = described("CREATING", "ACTIVE");
        target.restore_summary = Some(extenddb_core::types::RestoreSummary {
            source_backup_arn: None,
            source_table_arn: None,
            restore_date_time: 0.0,
            restore_in_progress: true,
        });
        assert_eq!(
            in_use(refuse_by_table_state(request, &target)),
            format!("Table {TABLE} is not in ACTIVE state")
        );
    }
    // A Delete while a GSI is CREATING (the table ACTIVE or UPDATING) or
    // DELETING (the table UPDATING): the one online index limit.
    for (status, gsi) in [
        ("ACTIVE", "CREATING"),
        ("UPDATING", "CREATING"),
        ("UPDATING", "DELETING"),
    ] {
        assert_eq!(
            limit(refuse_by_table_state(&delete, &described(status, gsi))),
            ONLINE_INDEX_LIMIT,
            "{status} {gsi}"
        );
    }
    // A Delete while the table is UPDATING from a capacity change.
    assert_eq!(
        in_use(refuse_by_table_state(
            &delete,
            &described("UPDATING", "ACTIVE")
        )),
        format!(
            "Attempt to change a resource which is still in use: Can't create or delete indexes \
             while table IOPS are being updated. Table: {TABLE}"
        )
    );
    // A window opened by a stream change looks the same to the engine, which
    // keeps no cause for UPDATING, so it gets the same text. The service
    // answers its stream text there instead (measured 2026-12-28); a known
    // difference.
    let mut stream_window = described("UPDATING", "ACTIVE");
    stream_window.stream_specification = Some(
        serde_json::from_value(json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}))
            .expect("a stream specification"),
    );
    assert_eq!(
        in_use(refuse_by_table_state(&delete, &stream_window)),
        format!(
            "Attempt to change a resource which is still in use: Can't create or delete indexes \
             while table IOPS are being updated. Table: {TABLE}"
        )
    );
    // An Update in that window, and either action on an ACTIVE table, pass on
    // to the LSI texts.
    assert!(refuse_by_table_state(&update, &described("UPDATING", "ACTIVE")).is_ok());
    assert!(refuse_by_table_state(&delete, &described("ACTIVE", "ACTIVE")).is_ok());
    assert_eq!(
        validation(
            refuse_actions_on_local_indexes(&update, &described("ACTIVE", "ACTIVE"))
                .map(|()| json!({}))
        ),
        UPDATE_REFUSED
    );
    assert_eq!(
        validation(
            refuse_actions_on_local_indexes(&delete, &described("ACTIVE", "ACTIVE"))
                .map(|()| json!({}))
        ),
        DELETE_REFUSED
    );
    // A request that names no LSI, or names it in another case, is left to the
    // other checks, whatever the table's state.
    for name in ["GsiTwo", "lsione", "LSIONE"] {
        let other =
            input(json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": name}}]}));
        assert!(refuse_by_table_state(&other, &described("DELETING", "CREATING")).is_ok());
        assert!(refuse_by_table_state(&other, &described("UPDATING", "ACTIVE")).is_ok());
        assert!(refuse_actions_on_local_indexes(&other, &described("ACTIVE", "ACTIVE")).is_ok());
    }
}

/// The rules the service answers ahead of the LSI texts on an ACTIVE table,
/// measured on 2026-12-28, each twice, that this server checks after the
/// table is read.
#[tokio::test]
async fn the_rules_after_the_read_answer_ahead_of_the_lsi_refusal() {
    let ctx = context().await;
    table(&ctx).await;
    let before = kept(&ctx).await;
    let warm_low = json!({"Update": {"IndexName": "GsiOne", "WarmThroughput": {
        "ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1,
    }}});
    let bare = json!({"Update": {"IndexName": "LsiOne"}});
    let with_on_demand =
        json!({"Update": {"IndexName": "LsiOne", "OnDemandThroughput": on_demand()}});
    let delete = json!({"Delete": {"IndexName": "LsiOne"}});
    let lower = "One or more parameter values were invalid: Requested ReadUnitsPerSecond for \
                 WarmThroughput for index GsiOne is lower than current WarmThroughput, \
                 decreasing WarmThroughput is not supported";
    let table_class = "One or more parameter values were invalid: TableClass modification must be the only \
         operation in the request";
    let rows = [
        (
            json!({"GlobalSecondaryIndexUpdates": [bare, warm_low]}),
            lower,
        ),
        (
            json!({"GlobalSecondaryIndexUpdates": [warm_low, bare]}),
            lower,
        ),
        (
            json!({"GlobalSecondaryIndexUpdates": [with_on_demand, warm_low]}),
            lower,
        ),
        (
            json!({"TableClass": "STANDARD", "GlobalSecondaryIndexUpdates": [delete]}),
            table_class,
        ),
        (
            json!({"TableClass": "STANDARD", "GlobalSecondaryIndexUpdates": [with_on_demand]}),
            table_class,
        ),
    ];
    for (members, expected) in rows {
        let answer = validation(call(&ctx, "UpdateTable", updates(members.clone())).await);
        assert_eq!(answer, expected, "{members}");
        assert_eq!(kept(&ctx).await, before, "{members}");
    }
    // A name in another case is an index the table does not have.
    let other_case = call(
        &ctx,
        "UpdateTable",
        updates(json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "lsione"}}]})),
    )
    .await;
    match other_case {
        Err(DynamoDbError::ResourceNotFoundException(m)) => {
            assert_eq!(
                m,
                format!("Requested resource not found: Index lsione for table {TABLE}")
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(kept(&ctx).await, before);
}

/// The one online index limit for a vector index action beside an LSI
/// action, which the engine checks before the table state and the LSI texts.
/// The service answers that limit for a GSI action beside a vector index
/// action (measured 2026-12-17); not measured with an LSI named.
#[tokio::test]
async fn the_vector_online_index_limit_answers_ahead_of_the_lsi_refusal() {
    let ctx = context().await;
    table(&ctx).await;
    let before = kept(&ctx).await;
    let answer = call(
        &ctx,
        "UpdateTable",
        updates(json!({
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "LsiOne"}}],
            "VectorIndexUpdates": [{"Delete": {"IndexName": "NoVector"}}],
        })),
    )
    .await;
    match answer {
        Err(DynamoDbError::LimitExceededException(m)) => assert_eq!(m, ONLINE_INDEX_LIMIT),
        other => panic!("{other:?}"),
    }
    assert_eq!(kept(&ctx).await, before);
}

/// The table state refusal runs on the request path: a table that is still
/// CREATING answers "Table is being created" for an LSI action, measured
/// right after CreateTable on 2026-12-28, each twice.
#[tokio::test]
async fn a_creating_table_answers_ahead_of_the_lsi_refusal() {
    let ctx = context_with_delay("3600").await;
    create_creating_table(&ctx).await;
    // The third row is an LSI Update carrying WarmThroughput, which the
    // service answered with the same text on a CREATING table (measured
    // twice): the status refusal comes ahead of the WarmThroughput rules.
    for update in [
        json!([{"Delete": {"IndexName": "LsiOne"}}]),
        json!([{"Update": {"IndexName": "LsiOne", "OnDemandThroughput": on_demand()}}]),
        json!([{"Update": {"IndexName": "LsiOne", "WarmThroughput": {
            "ReadUnitsPerSecond": 12000, "WriteUnitsPerSecond": 4000,
        }}}]),
        // Not measured: a GSI warm decrease, which the WarmThroughput rules
        // refuse on an ACTIVE table, beside an LSI Update.
        json!([
            {"Update": {"IndexName": "LsiOne", "OnDemandThroughput": on_demand()}},
            {"Update": {"IndexName": "GsiOne", "WarmThroughput": {
                "ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1,
            }}},
        ]),
    ] {
        let answer = call(
            &ctx,
            "UpdateTable",
            updates(json!({"GlobalSecondaryIndexUpdates": update})),
        )
        .await;
        match answer {
            Err(DynamoDbError::ResourceInUseException(m)) => assert_eq!(
                m,
                format!(
                    "Attempt to change a resource which is still in use: Table is being created: {TABLE}"
                ),
                "{update}"
            ),
            other => panic!("{update}: {other:?}"),
        }
    }
}

/// Create the measured table's keys, LSI and GSI; with a delay set it stays
/// CREATING.
async fn create_creating_table(ctx: &OperationContext) {
    let keys_only = json!({"ProjectionType": "KEYS_ONLY"});
    call(
        ctx,
        "CreateTable",
        json!({
            "TableName": TABLE,
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "lsiSk", "AttributeType": "S"},
                {"AttributeName": "gpk", "AttributeType": "S"},
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "LsiOne",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsiSk", "KeyType": "RANGE"},
                ],
                "Projection": keys_only,
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "GsiOne",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": keys_only,
            }],
            "BillingMode": "PAY_PER_REQUEST",
        }),
    )
    .await
    .expect("CreateTable");
}

/// The one online index limit for a vector index action comes ahead of the
/// table state refusal, as the engine orders the two for any request. Not
/// measured on the service with an LSI named on a CREATING table.
#[tokio::test]
async fn the_vector_online_index_limit_answers_ahead_of_the_table_state() {
    let ctx = context_with_delay("3600").await;
    create_creating_table(&ctx).await;
    let answer = call(
        &ctx,
        "UpdateTable",
        updates(json!({
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "LsiOne"}}],
            "VectorIndexUpdates": [{"Delete": {"IndexName": "NoVector"}}],
        })),
    )
    .await;
    match answer {
        Err(DynamoDbError::LimitExceededException(m)) => assert_eq!(m, ONLINE_INDEX_LIMIT),
        other => panic!("{other:?}"),
    }
}
