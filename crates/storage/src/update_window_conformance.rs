// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Backend-independent check of the `UPDATING` window that `UpdateTable`
//! opens, run by each backend's own test suite against a real database.
//!
//! With `control_plane_delay_seconds` at 3600:
//!
//! - A `ProvisionedThroughput` equal to the stored units, a `TableClass` of
//!   `STANDARD` on a `STANDARD` table and a `BillingMode` of
//!   `PAY_PER_REQUEST` on an on-demand table each answer `ACTIVE` and open no
//!   window, as before windows existed. A switch of that on-demand table to
//!   `PROVISIONED` is then accepted.
//! - Of [`CONCURRENT`] capacity changes sent at the same moment, one applies
//!   and answers `UPDATING`. Each other one gets the service's
//!   `ResourceInUseException` text, as
//!   [`StorageError::IndexesInUse`](crate::error::StorageError::IndexesInUse).
//!   The table then reports `UPDATING` and the units of the change that
//!   applied.
//! - A `DeletionProtectionEnabled` change inside that window answers `ACTIVE`.
//!
//! With `control_plane_delay_seconds` at 0, the on-demand ceilings
//! (`UpdateTableInput::on_demand_after`):
//!
//! - Of two one-member `OnDemandThroughput` changes sent at the same moment,
//!   each keeps its member, [`ON_DEMAND_PAIRS`] times in a row.
//! - A -1 is stored as absent.
//! - A `PROVISIONED` table that holds ceilings holds none once it switches to
//!   `PAY_PER_REQUEST`.

use futures::future::{BoxFuture, join_all};
use serde_json::{Value, json};

use extenddb_core::types::{
    CreateTableInput, DescribeTableInput, OnDemandThroughput, TableDescription, TableStatus,
    UpdateTableInput,
};

use crate::TableEngine;
use crate::error::StorageError;

/// The capacity changes sent at the same moment.
pub const CONCURRENT: i64 = 8;

/// The pairs of one-member `OnDemandThroughput` changes sent at the same
/// moment.
pub const ON_DEMAND_PAIRS: i64 = 25;

/// Writes `control_plane_delay_seconds` in the backend's settings.
pub type SetDelay<'a> = &'a (dyn Fn(&'static str) -> BoxFuture<'static, ()> + Sync);

/// Run the check on tables named `<prefix>p` and `<prefix>d` of `account_id`.
pub async fn run(
    engine: &dyn TableEngine,
    account_id: &str,
    prefix: &str,
    set_delay: SetDelay<'_>,
) {
    let provisioned = format!("{prefix}p");
    let on_demand = format!("{prefix}d");
    set_delay("0").await;
    create(
        engine,
        account_id,
        &provisioned,
        &json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
    )
    .await;
    create(
        engine,
        account_id,
        &on_demand,
        &json!({"BillingMode": "PAY_PER_REQUEST"}),
    )
    .await;
    set_delay("3600").await;

    for (table, members) in [
        (
            &provisioned,
            json!({"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
        ),
        (&provisioned, json!({"TableClass": "STANDARD"})),
        (&on_demand, json!({"BillingMode": "PAY_PER_REQUEST"})),
    ] {
        let desc = update(engine, account_id, table, &members)
            .await
            .unwrap_or_else(|e| panic!("{members}: {e:?}"));
        assert_eq!(
            desc.table_status,
            TableStatus::Active,
            "{members}: the response"
        );
        assert_eq!(
            status(engine, account_id, table).await,
            TableStatus::Active,
            "{members}: after"
        );
    }
    let switch = json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}});
    let desc = update(engine, account_id, &on_demand, &switch)
        .await
        .expect("a switch after the requests that change nothing");
    assert_eq!(desc.table_status, TableStatus::Updating, "the switch");

    let answers = join_all((0..CONCURRENT).map(|i| {
        let members = json!({"ProvisionedThroughput":
            {"ReadCapacityUnits": 6 + i, "WriteCapacityUnits": 6 + i}});
        let table = &provisioned;
        async move { update(engine, account_id, table, &members).await }
    }))
    .await;
    let iops = format!(
        "Attempt to change a resource which is still in use: Table IOPS are currently being \
         updated. Table: {provisioned}"
    );
    let mut applied = Vec::new();
    for (i, answer) in (0..).zip(&answers) {
        match answer {
            Ok(desc) => {
                assert_eq!(desc.table_status, TableStatus::Updating, "change {i}");
                applied.push(6 + i);
            }
            Err(StorageError::IndexesInUse(m)) if *m == iops => {}
            Err(e) => panic!("change {i}: {e:?}"),
        }
    }
    assert_eq!(
        applied.len(),
        1,
        "changes applied: {applied:?} of {answers:?}"
    );
    let desc = describe(engine, account_id, &provisioned).await;
    assert_eq!(desc.table_status, TableStatus::Updating);
    let units = (
        desc.provisioned_throughput.read_capacity_units,
        desc.provisioned_throughput.write_capacity_units,
    );
    assert_eq!(units, (applied[0], applied[0]), "the stored units");

    let desc = update(
        engine,
        account_id,
        &provisioned,
        &json!({"DeletionProtectionEnabled": false}),
    )
    .await
    .expect("a DeletionProtectionEnabled change inside the window");
    assert_eq!(
        desc.table_status,
        TableStatus::Active,
        "DeletionProtectionEnabled"
    );
    decreases(engine, account_id, &format!("{prefix}c"), set_delay).await;
    set_delay("0").await;
    on_demand_ceilings(engine, account_id, prefix).await;
}

/// The on-demand checks of the module doc, on tables named `<prefix>o` and
/// `<prefix>c`.
async fn on_demand_ceilings(engine: &dyn TableEngine, account_id: &str, prefix: &str) {
    let table = format!("{prefix}o");
    create(
        engine,
        account_id,
        &table,
        &json!({"BillingMode": "PAY_PER_REQUEST"}),
    )
    .await;
    for i in 0..ON_DEMAND_PAIRS {
        let members = [
            json!({"OnDemandThroughput": {"MaxReadRequestUnits": 10 + i}}),
            json!({"OnDemandThroughput": {"MaxWriteRequestUnits": 100 + i}}),
        ];
        for answer in join_all(
            members
                .iter()
                .map(|m| update(engine, account_id, &table, m)),
        )
        .await
        {
            answer.unwrap_or_else(|e| panic!("pair {i}: {e:?}"));
        }
        let stored = ceilings(engine, account_id, &table).await;
        assert_eq!(stored, (Some(10 + i), Some(100 + i)), "pair {i}");
    }
    let minus_one = json!({"OnDemandThroughput": {"MaxReadRequestUnits": -1}});
    update(engine, account_id, &table, &minus_one)
        .await
        .expect("a -1");
    let stored = ceilings(engine, account_id, &table).await;
    assert_eq!(stored, (None, Some(99 + ON_DEMAND_PAIRS)), "after a -1");

    let switched = format!("{prefix}c");
    create(
        engine,
        account_id,
        &switched,
        &json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
        "OnDemandThroughput": {"MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 10}}),
    )
    .await;
    update(
        engine,
        account_id,
        &switched,
        &json!({"BillingMode": "PAY_PER_REQUEST"}),
    )
    .await
    .expect("a switch to PAY_PER_REQUEST");
    let stored = ceilings(engine, account_id, &switched).await;
    assert_eq!(stored, (None, None), "after the switch to PAY_PER_REQUEST");
}

/// The table's stored ceilings, read and write.
async fn ceilings(
    engine: &dyn TableEngine,
    account_id: &str,
    table: &str,
) -> (Option<i64>, Option<i64>) {
    let odt = describe(engine, account_id, table)
        .await
        .on_demand_throughput
        .unwrap_or(OnDemandThroughput::UNSET);
    (odt.max_read_request_units, odt.max_write_request_units)
}

/// Decreases of a provisioned table: each request that lowers a unit stamps
/// `LastDecreaseDateTime` and counts once, one that raises both units keeps
/// both, and inside a window the latest decrease is not counted yet.
async fn decreases(
    engine: &dyn TableEngine,
    account_id: &str,
    table: &str,
    set_delay: SetDelay<'_>,
) {
    let units = |read: i64, write: i64| json!({"ProvisionedThroughput": {"ReadCapacityUnits": read, "WriteCapacityUnits": write}});
    set_delay("0").await;
    create(
        engine,
        account_id,
        table,
        &json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 7}}),
    )
    .await;
    let counts = |desc: &TableDescription| {
        let pt = &desc.provisioned_throughput;
        (pt.number_of_decreases_today, pt.last_decrease_date_time)
    };
    assert_eq!(
        counts(&describe(engine, account_id, table).await),
        (0, None)
    );
    let mut last = None;
    for (i, (read, write)) in [(4, 6), (3, 6), (9, 2)].into_iter().enumerate() {
        let desc = update(engine, account_id, table, &units(read, write))
            .await
            .expect("a decrease");
        let (count, stamp) = counts(&desc);
        assert_eq!(
            (count, stamp.is_some()),
            (i as i64 + 1, true),
            "{read}/{write}"
        );
        last = stamp;
    }
    let mixed = describe(engine, account_id, table).await;
    assert_eq!(
        mixed.provisioned_throughput.last_increase_date_time, last,
        "a request that lowers one unit and raises the other stamps both"
    );
    let raised = update(engine, account_id, table, &units(10, 3))
        .await
        .expect("a raise");
    assert_eq!(counts(&raised), (3, last), "a raise keeps both");
    assert_eq!(
        counts(&describe(engine, account_id, table).await),
        (3, last)
    );

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    set_delay("3600").await;
    let lowered = update(engine, account_id, table, &units(2, 2))
        .await
        .expect("a decrease sent with a window of 3600 s");
    assert_eq!(lowered.table_status, TableStatus::Updating);
    let (count, stamp) = counts(&lowered);
    assert_eq!((count, stamp > last), (3, true), "the response");
    assert_eq!(
        counts(&describe(engine, account_id, table).await).0,
        3,
        "inside the window"
    );
}

/// `{"TableName": table}` with `members` added.
fn request(table: &str, members: &Value) -> Value {
    let mut body = json!({"TableName": table});
    for (k, v) in members.as_object().expect("members") {
        body[k] = v.clone();
    }
    body
}

async fn create(engine: &dyn TableEngine, account_id: &str, table: &str, members: &Value) {
    let mut body = request(table, members);
    body["KeySchema"] = json!([{"AttributeName": "pk", "KeyType": "HASH"}]);
    body["AttributeDefinitions"] = json!([{"AttributeName": "pk", "AttributeType": "S"}]);
    let input: CreateTableInput = serde_json::from_value(body).expect("CreateTable input");
    engine
        .create_table(account_id, input)
        .await
        .expect("CreateTable");
    for _ in 0..100 {
        if status(engine, account_id, table).await == TableStatus::Active {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("{table} is not ACTIVE 10 s after CreateTable");
}

async fn update(
    engine: &dyn TableEngine,
    account_id: &str,
    table: &str,
    members: &Value,
) -> Result<TableDescription, StorageError> {
    let input: UpdateTableInput =
        serde_json::from_value(request(table, members)).expect("UpdateTable input");
    engine.update_table(account_id, input).await
}

async fn describe(engine: &dyn TableEngine, account_id: &str, table: &str) -> TableDescription {
    let input = DescribeTableInput {
        table_name: table.to_owned(),
    };
    engine
        .describe_table(account_id, input)
        .await
        .expect("DescribeTable")
}

async fn status(engine: &dyn TableEngine, account_id: &str, table: &str) -> TableStatus {
    describe(engine, account_id, table).await.table_status
}
