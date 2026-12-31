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
//! - Inside the window of a stream enable, a `TableClass` change, and a
//!   `TableClass` change or a billing switch on a table with GSI `gi1`, each
//!   second request and a DeleteTable get the text that names the first
//!   change (measured in us-east-1 on 2026-12-24 and 2026-12-31).
//!
//! With `control_plane_delay_seconds` at 0, the on-demand ceilings
//! (`UpdateTableInput::on_demand_after`):
//!
//! - Of two one-member `OnDemandThroughput` changes sent at the same moment,
//!   each keeps its member, [`ON_DEMAND_PAIRS`] times in a row.
//! - A -1 is stored as absent.
//! - A `PROVISIONED` table that holds ceilings holds none once it switches to
//!   `PAY_PER_REQUEST`.
//!
//! Decreases (`LastDecreaseDateTime` and `NumberOfDecreasesToday`), on a table
//! named `<prefix>n`:
//!
//! - With a delay of 0, each request that lowers a unit stamps the instant and
//!   counts once, a request that lowers one unit and raises the other stamps
//!   both instants, and a raise keeps the instant and the count.
//! - Of two decreases sent at the same moment with a delay of 0, each one
//!   that answers success counts, and the other gets the same
//!   `ResourceInUseException` text, [`DECREASE_PAIRS`] times in a row. No count
//!   is lost.
//! - With a delay of 3600, the latest decrease is stamped and not counted
//!   until its window ends.

use futures::future::{BoxFuture, join_all};
use serde_json::{Value, json};

use extenddb_core::types::{
    CreateTableInput, DeleteTableInput, DescribeTableInput, OnDemandThroughput, TableDescription,
    TableStatus, UpdateTableInput,
};

use crate::TableEngine;
use crate::error::StorageError;

/// The capacity changes sent at the same moment.
pub const CONCURRENT: i64 = 8;

/// The pairs of one-member `OnDemandThroughput` changes sent at the same
/// moment.
pub const ON_DEMAND_PAIRS: i64 = 25;

/// The pairs of decreases sent at the same moment with a delay of 0.
pub const DECREASE_PAIRS: i64 = 12;

/// Writes `control_plane_delay_seconds` in the backend's settings.
pub type SetDelay<'a> = &'a (dyn Fn(&'static str) -> BoxFuture<'static, ()> + Sync);

/// Run the check on tables named `<prefix>p`, `<prefix>d`, `<prefix>n`,
/// `<prefix>o` and `<prefix>c` of `account_id`.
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
    named_windows(engine, account_id, prefix, set_delay).await;
    decreases(engine, account_id, &format!("{prefix}n"), set_delay).await;
    set_delay("0").await;
    on_demand_ceilings(engine, account_id, prefix).await;
}

/// The named windows of the module doc, on tables named `<prefix>s`,
/// `<prefix>k`, `<prefix>g` and `<prefix>h`, left at a delay of 3600.
async fn named_windows(
    engine: &dyn TableEngine,
    account_id: &str,
    prefix: &str,
    set_delay: SetDelay<'_>,
) {
    let pt5 = json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}});
    let mut with_gsi = pt5.clone();
    with_gsi["AttributeDefinitions"] = json!([{"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "g", "AttributeType": "S"}]);
    with_gsi["GlobalSecondaryIndexes"] = json!([{"IndexName": "gi1",
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}]);
    let [stream, class, switch_gsi, class_gsi] =
        ["s", "k", "g", "h"].map(|suffix| format!("{prefix}{suffix}"));
    set_delay("0").await;
    for (table, members) in [
        (&stream, &pt5),
        (&class, &pt5),
        (&switch_gsi, &with_gsi),
        (&class_gsi, &with_gsi),
    ] {
        create(engine, account_id, table, members).await;
    }
    set_delay("3600").await;
    let sia = json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"});
    for (table, first) in [
        (
            &stream,
            json!({"StreamSpecification":
            {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}}),
        ),
        (&class, sia.clone()),
        (&switch_gsi, json!({"BillingMode": "PAY_PER_REQUEST"})),
        (&class_gsi, sia.clone()),
    ] {
        let desc = update(engine, account_id, table, &first)
            .await
            .unwrap_or_else(|e| panic!("{table} {first}: {e:?}"));
        assert_eq!(desc.table_status, TableStatus::Updating, "{table} {first}");
    }
    let label = describe(engine, account_id, &stream)
        .await
        .latest_stream_label
        .expect("a stream label");
    let prefix_text = "Attempt to change a resource which is still in use: ";
    let pt6 = json!({"ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}});
    let create_gsi = json!({"AttributeDefinitions": [{"AttributeName": "h", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {"IndexName": "gi2",
        "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}}]});
    let in_stream =
        |what: &str| format!("{what} Table: {stream} Stream: {label} Operation: ENABLE");
    let in_class = |what: &str| {
        format!(
            "{what} when a table class update is in progress. Table: {class} \
             TableClassUpdateInProgress: STANDARD_INFREQUENT_ACCESS"
        )
    };
    let busy = |table: &str| format!("Index is being updated.  Table: {table} Index: gi1");
    let rows = [
        (
            &stream,
            pt6.clone(),
            in_stream("Can't change table IOPS when stream status is being updated."),
        ),
        (
            &stream,
            sia.clone(),
            in_stream("Can't update table class when stream status is being updated."),
        ),
        (
            &stream,
            json!({"StreamSpecification": {"StreamEnabled": false}}),
            in_stream("A stream status change is currently in progress."),
        ),
        (
            &stream,
            create_gsi.clone(),
            in_stream("Can't create or delete an index when stream status is being updated."),
        ),
        (&class, pt6.clone(), in_class("Can't change table IOPS")),
        (
            &class,
            json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}}),
            in_class("Can't change stream status"),
        ),
        (
            &class,
            create_gsi.clone(),
            in_class("Can't create or delete an index"),
        ),
        (
            &switch_gsi,
            json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gi1"}}]}),
            busy(&switch_gsi),
        ),
        (
            &class_gsi,
            json!({"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gi1",
                "ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}}}]}),
            busy(&class_gsi),
        ),
    ];
    for (table, members, want) in rows {
        match update(engine, account_id, table, &members).await {
            Err(StorageError::IndexesInUse(m)) => {
                assert_eq!(m, format!("{prefix_text}{want}"), "{table} {members}");
            }
            other => panic!("{table} {members}: {other:?}"),
        }
    }
    let in_indexes = "Cannot delete table while indexes are being created, updated, or deleted.";
    for (table, want) in [
        (
            &stream,
            "Cannot delete table while stream is being enabled/disabled.".to_owned(),
        ),
        (
            &class,
            format!("Table: {class} is in the process of being updated."),
        ),
        (&switch_gsi, in_indexes.to_owned()),
        (&class_gsi, in_indexes.to_owned()),
    ] {
        let input = DeleteTableInput {
            table_name: table.clone(),
        };
        match engine.delete_table(account_id, input).await {
            Err(StorageError::IndexesInUse(m)) => {
                assert_eq!(m, format!("{prefix_text}{want}"), "DeleteTable {table}");
            }
            other => panic!("DeleteTable {table}: {other:?}"),
        }
    }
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

    // With no window, of two requests that each lower a unit and are sent at
    // the same moment each one that answers success counts, and the other is
    // refused as a change in a window. No count is lost. Each request lowers a
    // unit whichever runs first. A midnight UTC inside a trial restarts the
    // count and fails it; shortcut: not guarded, a trial lasts milliseconds.
    let iops = format!(
        "Attempt to change a resource which is still in use: Table IOPS are currently being \
         updated. Table: {table}"
    );
    for trial in 0..DECREASE_PAIRS {
        let before = counts(&describe(engine, account_id, table).await).0;
        let answers = join_all(
            [units(9, 3), units(10, 2)]
                .map(|members| async move { update(engine, account_id, table, &members).await }),
        )
        .await;
        let mut applied = 0;
        for answer in &answers {
            match answer {
                Ok(_) => applied += 1,
                Err(StorageError::IndexesInUse(m)) if *m == iops => {}
                Err(e) => panic!("trial {trial}: {e:?}"),
            }
        }
        assert!(applied >= 1, "trial {trial}: {answers:?}");
        assert_eq!(
            counts(&describe(engine, account_id, table).await).0,
            before + applied,
            "trial {trial}: concurrent decreases with no window: {answers:?}"
        );
        update(engine, account_id, table, &units(10, 3))
            .await
            .expect("a raise between trials");
    }
    let (counted, stamp) = counts(&describe(engine, account_id, table).await);
    last = stamp;

    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    set_delay("3600").await;
    let lowered = update(engine, account_id, table, &units(2, 2))
        .await
        .expect("a decrease sent with a window of 3600 s");
    assert_eq!(lowered.table_status, TableStatus::Updating);
    let (count, stamp) = counts(&lowered);
    assert_eq!((count, stamp > last), (counted, true), "the response");
    assert_eq!(
        counts(&describe(engine, account_id, table).await).0,
        counted,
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
    if body.get("AttributeDefinitions").is_none() {
        body["AttributeDefinitions"] = json!([{"AttributeName": "pk", "AttributeType": "S"}]);
    }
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
