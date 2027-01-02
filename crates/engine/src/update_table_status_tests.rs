// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `TableStatus` an `UpdateTable` answers, what the table serves while
//! that status lasts, the `LastIncreaseDateTime` a raise stamps, and the units
//! of an on-demand table, against the SQLite backend in process. The expected
//! answers are Amazon DynamoDB's, measured in us-east-1 on 2026-11-13,
//! 2026-11-14, 2026-11-16, 2026-11-17, 2026-11-19, 2026-12-18 and 2026-12-28
//! on tables keyed on one S attribute.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::epoch_seconds_now;
use extenddb_storage::server_components::ServerComponentsOptions;
use serde_json::{Value, json};

use crate::{AuthorizedKeyInfo, BackupRuntime, OperationContext, dispatch};

const KEY: &str = "pk";
const SERVER: &str = "127.0.0.1:8000";

/// A context over a fresh in-memory catalog whose `control_plane_delay_seconds`
/// is 0, so a created table is ACTIVE at once, and the catalog's settings, to
/// set the delay before an update.
async fn context() -> (OperationContext, Arc<dyn extenddb_storage::CatalogStore>) {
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
    set_delay(&settings, "0").await;
    let account_id = settings
        .default_account_id()
        .await
        .expect("the default account is read")
        .expect("the catalog has a default account");
    let ctx = OperationContext {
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
    };
    (ctx, settings)
}

async fn set_delay(settings: &Arc<dyn extenddb_storage::CatalogStore>, delay: &str) {
    settings
        .set_setting("control_plane_delay_seconds", delay)
        .await
        .expect("the delay is set");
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

async fn describe(ctx: &OperationContext, table: &str) -> Value {
    call(ctx, "DescribeTable", json!({"TableName": table}))
        .await
        .expect("DescribeTable")["Table"]
        .clone()
}

async fn describe_status(ctx: &OperationContext, table: &str) -> Value {
    describe(ctx, table).await["TableStatus"].clone()
}

/// `{"TableName": table}` with `members` added.
fn request(table: &str, members: &Value) -> Value {
    let mut body = json!({"TableName": table});
    for (k, v) in members.as_object().expect("members") {
        body[k] = v.clone();
    }
    body
}

/// Create `table`, keyed on one S attribute, with `members` added to the
/// request. With no delay set it is ACTIVE once this returns.
async fn create(ctx: &OperationContext, table: &str, members: &Value) {
    let mut body = request(table, members);
    body["KeySchema"] = json!([{"AttributeName": KEY, "KeyType": "HASH"}]);
    body["AttributeDefinitions"] = json!([{"AttributeName": KEY, "AttributeType": "S"}]);
    call(ctx, "CreateTable", body).await.expect("CreateTable");
    assert_eq!(describe_status(ctx, table).await, "ACTIVE", "{table}");
}

async fn update(
    ctx: &OperationContext,
    table: &str,
    members: &Value,
) -> Result<Value, DynamoDbError> {
    call(ctx, "UpdateTable", request(table, members)).await
}

fn units(read: i64, write: i64) -> Value {
    json!({"ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}})
}

fn provisioned(read: i64, write: i64) -> Value {
    let mut members = units(read, write);
    members["BillingMode"] = json!("PROVISIONED");
    members
}

fn on_demand() -> Value {
    json!({"BillingMode": "PAY_PER_REQUEST"})
}

/// One change of each kind that opens the window: the table before the
/// request and the request's members. The service answered UPDATING, and its
/// DescribeTable right after reported UPDATING too.
fn rows() -> [(Value, Value); 4] {
    [
        (
            provisioned(5, 5),
            json!({"ProvisionedThroughput": {"ReadCapacityUnits": 9, "WriteCapacityUnits": 11}}),
        ),
        (provisioned(5, 5), json!({"BillingMode": "PAY_PER_REQUEST"})),
        (
            on_demand(),
            json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        ),
        (
            on_demand(),
            json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}}),
        ),
    ]
}

/// Each row: UPDATING in the response and in the DescribeTable right after,
/// and ACTIVE once `control_plane_delay_seconds` has passed.
#[tokio::test]
async fn each_change_answers_updating_until_the_window_ends() {
    let (ctx, settings) = context().await;
    for (i, (before, members)) in rows().into_iter().enumerate() {
        let table = format!("tbl{i}");
        set_delay(&settings, "0").await;
        create(&ctx, &table, &before).await;
        set_delay(&settings, "1").await;
        let response = update(&ctx, &table, &members)
            .await
            .unwrap_or_else(|e| panic!("row {i} {members}: {e:?}"));
        assert_eq!(
            response["TableDescription"]["TableStatus"], "UPDATING",
            "row {i} {members}: the response"
        );
        assert_eq!(
            describe_status(&ctx, &table).await,
            "UPDATING",
            "row {i} {members}: DescribeTable right after"
        );
        tokio::time::sleep(Duration::from_millis(1100)).await;
        assert_eq!(
            describe_status(&ctx, &table).await,
            "ACTIVE",
            "row {i} {members}: after the window"
        );
    }
}

/// Inside a capacity change's window: another capacity change is refused
/// with the service's IOPS sentence; a `DeletionProtectionEnabled` change
/// answers ACTIVE while DescribeTable still says UPDATING; the item
/// operations, `UpdateTimeToLive` and (with the `backup` feature) `CreateBackup`
/// are served.
#[tokio::test]
async fn inside_a_window_a_capacity_change_is_refused_and_the_table_is_served() {
    let (ctx, settings) = context().await;
    create(&ctx, "tbl", &provisioned(5, 5)).await;
    set_delay(&settings, "3600").await;
    update(
        &ctx,
        "tbl",
        &json!({"ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}}),
    )
    .await
    .expect("the first change");
    assert_eq!(describe_status(&ctx, "tbl").await, "UPDATING");

    let iops = "Attempt to change a resource which is still in use: Table IOPS are currently \
                being updated. Table: tbl";
    for members in [
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": 20, "WriteCapacityUnits": 20}}),
        json!({"BillingMode": "PAY_PER_REQUEST"}),
    ] {
        let err = update(&ctx, "tbl", &members)
            .await
            .expect_err("refused inside the window");
        assert!(
            matches!(&err, DynamoDbError::ResourceInUseException(m) if m == iops),
            "{members}: {err:?}"
        );
    }

    for (operation, body, pointer, expected) in [
        (
            "UpdateTable",
            json!({"TableName": "tbl", "DeletionProtectionEnabled": true}),
            "/TableDescription/TableStatus",
            json!("ACTIVE"),
        ),
        (
            "PutItem",
            json!({"TableName": "tbl", "Item": {KEY: {"S": "a"}}}),
            "",
            json!({}),
        ),
        (
            "GetItem",
            json!({"TableName": "tbl", "Key": {KEY: {"S": "a"}}}),
            "/Item/pk/S",
            json!("a"),
        ),
        (
            "UpdateTimeToLive",
            json!({"TableName": "tbl",
                "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "ttl"}}),
            "/TimeToLiveSpecification/AttributeName",
            json!("ttl"),
        ),
        // Served only by a build with the `backup` feature.
        #[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
        (
            "CreateBackup",
            json!({"TableName": "tbl", "BackupName": "bkp"}),
            "/BackupDetails/BackupName",
            json!("bkp"),
        ),
    ] {
        let out = call(&ctx, operation, body)
            .await
            .unwrap_or_else(|e| panic!("{operation} inside the window: {e:?}"));
        assert_eq!(out.pointer(pointer), Some(&expected), "{operation}: {out}");
        assert_eq!(
            describe_status(&ctx, "tbl").await,
            "UPDATING",
            "after {operation}"
        );
    }
}

/// While `CreateTable` creates a table, the service answers `UpdateTimeToLive`
/// as for a missing table for the first 1.4 to 2.9 s, an enable and a disable
/// alike. After that it answers an enable `Table <name> is being created` and
/// a disable `TimeToLive is already disabled`. `DescribeTimeToLive` gets its
/// CREATING sentence throughout (measured 2026-12-24 and 2026-12-30, twice
/// each).
#[tokio::test]
async fn update_time_to_live_on_a_creating_table_answers_by_its_age() {
    let (ctx, settings) = context().await;
    set_delay(&settings, "3600").await;
    let mut body = request("tbl", &on_demand());
    body["KeySchema"] = json!([{"AttributeName": KEY, "KeyType": "HASH"}]);
    body["AttributeDefinitions"] = json!([{"AttributeName": KEY, "AttributeType": "S"}]);
    call(&ctx, "CreateTable", body).await.expect("CreateTable");
    assert_eq!(describe_status(&ctx, "tbl").await, "CREATING");
    let ttl = |enabled: bool| {
        call(
            &ctx,
            "UpdateTimeToLive",
            json!({"TableName": "tbl",
                "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": "ttl"}}),
        )
    };

    for enabled in [true, false] {
        let err = ttl(enabled).await.expect_err("refused while CREATING");
        assert!(
            matches!(&err, DynamoDbError::ResourceNotFoundException(_)),
            "new, Enabled {enabled}: {err:?}"
        );
    }
    // CreationDateTime is in whole seconds on SQLite.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let err = ttl(true).await.expect_err("enable refused while CREATING");
    assert!(
        matches!(&err, DynamoDbError::ResourceInUseException(m)
            if m == "Attempt to change a resource which is still in use: Table tbl is being created"),
        "old, enable: {err:?}"
    );
    let err = ttl(false)
        .await
        .expect_err("disable refused while CREATING");
    assert!(
        matches!(&err, DynamoDbError::ValidationException(m)
            if m == "TimeToLive is already disabled"),
        "old, disable: {err:?}"
    );
    let err = call(&ctx, "DescribeTimeToLive", json!({"TableName": "tbl"}))
        .await
        .expect_err("refused while CREATING");
    assert!(
        matches!(&err, DynamoDbError::ValidationException(m)
            if m.contains("while table is in CREATING state")),
        "{err:?}"
    );
    assert_eq!(describe_status(&ctx, "tbl").await, "CREATING");
}

/// Of capacity changes sent at the same moment, one applies and the others
/// get the IOPS sentence: the backend decides in the write that opens the
/// window, not from a status the engine read before it.
#[tokio::test]
async fn one_of_the_capacity_changes_sent_together_applies() {
    let (ctx, settings) = context().await;
    create(&ctx, "tbl", &provisioned(5, 5)).await;
    set_delay(&settings, "3600").await;
    let answers = futures::future::join_all((6..14).map(|units| {
        let members = json!({"ProvisionedThroughput":
            {"ReadCapacityUnits": units, "WriteCapacityUnits": units}});
        let ctx = &ctx;
        async move { update(ctx, "tbl", &members).await }
    }))
    .await;
    let iops = "Attempt to change a resource which is still in use: Table IOPS are currently \
                being updated. Table: tbl";
    for answer in &answers {
        if let Err(err) = answer {
            assert!(
                matches!(err, DynamoDbError::ResourceInUseException(m) if m == iops),
                "{err:?}"
            );
        }
    }
    assert_eq!(
        answers.iter().filter(|a| a.is_ok()).count(),
        1,
        "{answers:?}"
    );
}

/// With no control-plane delay the change applies at once and the response
/// says ACTIVE, as CreateTable answers ACTIVE at once then.
#[tokio::test]
async fn a_zero_delay_answers_active_at_once() {
    let (ctx, _settings) = context().await;
    create(&ctx, "tbl", &on_demand()).await;
    let response = update(
        &ctx,
        "tbl",
        &json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
    )
    .await
    .expect("UpdateTable");
    assert_eq!(response["TableDescription"]["TableStatus"], "ACTIVE");
    assert_eq!(describe_status(&ctx, "tbl").await, "ACTIVE");
}

/// What the service sent as the member: none, an instant from the request
/// on, or the instant the table reported before the request.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Sent {
    No,
    New,
    Kept,
}

/// The members of an `UpdateTable`, and what the service sent as the member
/// while the table was UPDATING and once it was ACTIVE again.
type Change = (Value, [Sent; 2]);

/// `ProvisionedThroughput.LastIncreaseDateTime` around capacity changes: the
/// table before, then each change in order. While UPDATING covers the
/// `UpdateTable` response and a `DescribeTable` right after. Measured in
/// us-east-1 on 2026-11-14, 2026-11-16 and 2026-11-19, and the last row, a
/// raise and then a lowering, on 2026-12-18. The service sent none after
/// `CreateTable`, and none in the `DeleteTable` response.
fn last_increase_rows() -> [(Value, Vec<Change>); 6] {
    use Sent::{Kept, New, No};
    [
        (
            provisioned(5, 7),
            vec![(units(9, 11), [New, New]), (units(12, 13), [New, New])],
        ),
        (provisioned(5, 7), vec![(units(9, 7), [New, New])]),
        (provisioned(5, 7), vec![(units(9, 6), [New, New])]),
        (provisioned(5, 7), vec![(units(4, 6), [No, No])]),
        (on_demand(), vec![(provisioned(5, 7), [New, No])]),
        (
            provisioned(5, 7),
            vec![(units(9, 11), [New, New]), (units(4, 6), [Kept, Kept])],
        ),
    ]
}

/// The member of `desc`, which must be epoch seconds with at most 3
/// decimals, as the service sends it, from `sent` to now to the millisecond.
fn last_increase(desc: &Value, sent: f64) -> Option<f64> {
    let member = &desc["ProvisionedThroughput"]["LastIncreaseDateTime"];
    let at = member.as_f64().or_else(|| {
        assert!(member.is_null(), "{member}");
        None
    })?;
    let decimals = member
        .to_string()
        .split_once('.')
        .map_or(0, |(_, d)| d.len());
    assert!(decimals <= 3, "{member}");
    assert!(
        sent - 1e-3 <= at && at <= epoch_seconds_now() + 1e-3,
        "{at} from {sent}"
    );
    Some(at)
}

/// The member of `desc`, held to `expected` for a request sent at `sent` to
/// a table that reported `reported` before it.
fn sent_member(desc: &Value, expected: Sent, sent: f64, reported: Option<f64>) -> Option<f64> {
    let at = last_increase(desc, if expected == Sent::Kept { 0.0 } else { sent });
    let held = match expected {
        Sent::No => at.is_none(),
        Sent::New => at.is_some(),
        Sent::Kept => at.is_some() && at == reported,
    };
    assert!(held, "{expected:?}, reported before {reported:?}: {desc}");
    at
}

#[tokio::test]
async fn a_raise_stamps_last_increase_date_time_as_measured() {
    let (ctx, settings) = context().await;
    for (i, (before, changes)) in last_increase_rows().into_iter().enumerate() {
        let table = format!("inc{i}");
        set_delay(&settings, "0").await;
        let created = epoch_seconds_now();
        create(&ctx, &table, &before).await;
        let after_create = describe(&ctx, &table).await;
        let mut reported = last_increase(&after_create, created);
        assert_eq!(reported, None, "row {i}");
        set_delay(&settings, "1").await;
        for (members, [updating, active]) in changes {
            let sent = epoch_seconds_now();
            let response = update(&ctx, &table, &members)
                .await
                .unwrap_or_else(|e| panic!("row {i} {members}: {e:?}"));
            let right_after = describe(&ctx, &table).await;
            for desc in [&response["TableDescription"], &right_after] {
                assert_eq!(desc["TableStatus"], "UPDATING", "row {i} {members}");
                sent_member(desc, updating, sent, reported);
            }
            tokio::time::sleep(Duration::from_millis(1100)).await;
            let settled = describe(&ctx, &table).await;
            assert_eq!(settled["TableStatus"], "ACTIVE", "row {i} {members}");
            reported = sent_member(&settled, active, sent, reported);
        }
        let deleted = call(&ctx, "DeleteTable", json!({"TableName": table}))
            .await
            .expect("DeleteTable");
        assert_eq!(
            last_increase(&deleted["TableDescription"], created),
            None,
            "row {i}: DeleteTable"
        );
    }
}

/// `ReadCapacityUnits` and `WriteCapacityUnits` of the table and of each
/// GSI in `desc`.
fn reported_units(desc: &Value) -> Vec<(Value, Value)> {
    let pt = |d: &Value| {
        let pt = &d["ProvisionedThroughput"];
        (
            pt["ReadCapacityUnits"].clone(),
            pt["WriteCapacityUnits"].clone(),
        )
    };
    let gsis = desc["GlobalSecondaryIndexes"].as_array().cloned();
    std::iter::once(pt(desc))
        .chain(gsis.iter().flatten().map(pt))
        .collect()
}

/// A switch to PAY_PER_REQUEST reports units 0 and 0 for the table and its
/// GSI in the response, while UPDATING and once ACTIVE, and keeps the
/// `LastIncreaseDateTime` of a raise before it. A switch back reports the
/// units it sets; the GSI's switch back needs an index `Update` (#716).
/// The index a GSI `Delete` lists as DELETING, and DeleteTable, report 0 and
/// 0 too; DeleteTable lists no GSI. Measured in us-east-1 on 2026-12-28, two
/// tables per sequence: PROVISIONED 5/7 raised to 9/11, switched to
/// PAY_PER_REQUEST and back to 3/4; 7/2 with a GSI at 1/9, switched, the GSI
/// deleted, then the table deleted.
#[tokio::test]
async fn an_on_demand_table_reports_zero_units_and_keeps_the_raise() {
    let (ctx, settings) = context().await;
    create(&ctx, "odt", &provisioned(5, 7)).await;
    update(&ctx, "odt", &units(9, 11)).await.expect("a raise");
    let raised =
        describe(&ctx, "odt").await["ProvisionedThroughput"]["LastIncreaseDateTime"].clone();
    assert!(raised.is_f64(), "{raised}");
    let mut body = request("odgsi", &provisioned(7, 2));
    body["KeySchema"] = json!([{"AttributeName": KEY, "KeyType": "HASH"}]);
    body["AttributeDefinitions"] = json!([
        {"AttributeName": KEY, "AttributeType": "S"},
        {"AttributeName": "g", "AttributeType": "S"}
    ]);
    body["GlobalSecondaryIndexes"] = json!([{
        "IndexName": "gsi",
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 9}
    }]);
    call(&ctx, "CreateTable", body).await.expect("CreateTable");

    let zero = (json!(0), json!(0));
    set_delay(&settings, "1").await;
    for (table, count) in [("odt", 1), ("odgsi", 2)] {
        let response = update(&ctx, table, &on_demand()).await.expect("the switch");
        let right_after = describe(&ctx, table).await;
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let settled = describe(&ctx, table).await;
        assert_eq!(settled["TableStatus"], "ACTIVE", "{table}");
        for desc in [&response["TableDescription"], &right_after, &settled] {
            assert_eq!(
                reported_units(desc),
                vec![zero.clone(); count],
                "{table}: {desc}"
            );
        }
        if table == "odt" {
            for desc in [&response["TableDescription"], &right_after, &settled] {
                let at = &desc["ProvisionedThroughput"]["LastIncreaseDateTime"];
                assert_eq!(at, &raised, "{desc}");
            }
        }
    }

    let back = provisioned(3, 4);
    let response = update(&ctx, "odt", &back).await.expect("the switch back");
    assert_eq!(
        reported_units(&response["TableDescription"]),
        [(json!(3), json!(4))]
    );
    let dropped = json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gsi"}}]});
    let response = update(&ctx, "odgsi", &dropped).await.expect("the Delete");
    let entry = &response["TableDescription"]["GlobalSecondaryIndexes"][0];
    assert_eq!(entry["IndexStatus"], "DELETING", "{response}");
    assert_eq!(
        reported_units(&response["TableDescription"]),
        [zero.clone(), zero.clone()]
    );
    let deleted = call(&ctx, "DeleteTable", json!({"TableName": "odgsi"}))
        .await
        .expect("DeleteTable");
    assert_eq!(reported_units(&deleted["TableDescription"]), [zero]);
}
