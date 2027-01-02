// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    StreamChangeStamp, WindowChange, WindowStamps, refuse_delete_in_window,
    refuse_update_in_window, window_change,
};
use crate::error::StorageError;
use crate::util::{StoredCapacity, TableThroughputRecord, WindowCause};
use extenddb_core::types::UpdateTableInput;
use serde_json::json;

const NOW: f64 = 1_798_000_000.5;
const SIA: &str = "STANDARD_INFREQUENT_ACCESS";
const LABEL: &str = "2026-12-24T07:26:57.600";

fn stored() -> StoredCapacity<'static> {
    StoredCapacity {
        pay_per_request: false,
        units: (5, 5),
        table_class: None,
    }
}

fn input(members: serde_json::Value) -> UpdateTableInput {
    let mut body = members;
    body["TableName"] = json!("t");
    serde_json::from_value(body).expect("an UpdateTable input")
}

fn text(e: Option<StorageError>) -> Option<String> {
    e.map(|e| match e {
        StorageError::IndexesInUse(t) => t,
        other => panic!("{other:?}"),
    })
}

fn gi1() -> Vec<String> {
    vec!["gi1".to_owned()]
}

/// The window that ends at `UNTIL` is named by the cause stored with the
/// same end. Any other record reads as a units change.
#[test]
fn the_stored_cause_of_the_window_names_it() {
    const UNTIL: f64 = 1_798_000_005.7;
    let stamp = |at: f64, cause| {
        Some(super::CapacityStamp {
            window_until: Some(at),
            window_cause: cause,
        })
    };
    let rows = [
        (None, WindowChange::Capacity),
        (stamp(UNTIL, None), WindowChange::Capacity),
        (
            stamp(UNTIL, Some(WindowCause::Units)),
            WindowChange::Capacity,
        ),
        (
            stamp(UNTIL + 0.001, Some(WindowCause::BillingMode)),
            WindowChange::Switch { indexes: gi1() },
        ),
        (
            stamp(UNTIL, Some(WindowCause::TableClass)),
            WindowChange::Class {
                class: Some(SIA.to_owned()),
                indexes: gi1(),
            },
        ),
        (
            stamp(UNTIL, Some(WindowCause::Stream)),
            WindowChange::Stream {
                label: LABEL.to_owned(),
                enabled: false,
            },
        ),
        // The cause of an earlier window, even one 10 ms earlier.
        (
            stamp(UNTIL - 0.01, Some(WindowCause::TableClass)),
            WindowChange::Capacity,
        ),
        (
            stamp(UNTIL - 10.0, Some(WindowCause::Stream)),
            WindowChange::Capacity,
        ),
    ];
    let indexes = gi1();
    for (capacity, want) in rows {
        let stamps = WindowStamps {
            class: Some(SIA),
            stream: Some(StreamChangeStamp { enabled: false }),
            label: Some(LABEL),
            capacity,
            indexes: &indexes,
        };
        assert_eq!(window_change(stamps, UNTIL), want, "{capacity:?}");
    }
}

/// The record each change that opens a window writes, read back as the
/// stamp `window_change` reads.
#[test]
fn each_change_stores_its_cause_with_the_end_of_its_window() {
    let pt = json!({"ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 7}});
    let rows = [
        (
            json!({"BillingMode": "PAY_PER_REQUEST"}),
            WindowCause::BillingMode,
        ),
        (
            json!({"BillingMode": "PROVISIONED",
                "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 3}}),
            WindowCause::Units,
        ),
        (pt.clone(), WindowCause::Units),
        (json!({"TableClass": SIA}), WindowCause::TableClass),
        (
            json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}}),
            WindowCause::Stream,
        ),
    ];
    let stored_record = TableThroughputRecord {
        read_capacity_units: 5,
        write_capacity_units: 5,
        ..TableThroughputRecord::default()
    };
    for (members, want) in rows {
        let record = TableThroughputRecord::for_request(
            Some(stored_record),
            &stored(),
            &input(members.clone()),
            Some(NOW),
        )
        .expect("a record");
        let value = serde_json::to_value(record).expect("json");
        let stamp: super::CapacityStamp = serde_json::from_value(value).expect("a stamp");
        assert_eq!(
            (stamp.window_until, stamp.window_cause),
            (Some(NOW), Some(want)),
            "{members}"
        );
        if members.get("ProvisionedThroughput").is_none() {
            assert_eq!(
                (record.read_capacity_units, record.write_capacity_units),
                (5, 5)
            );
        }
    }
    // A switch from PAY_PER_REQUEST is a switch whatever units it sets.
    let on_demand = StoredCapacity {
        pay_per_request: true,
        ..stored()
    };
    let back = input(json!({"BillingMode": "PROVISIONED",
        "ProvisionedThroughput": {"ReadCapacityUnits": 3, "WriteCapacityUnits": 3}}));
    let record = TableThroughputRecord::for_request(None, &on_demand, &back, Some(NOW));
    assert_eq!(
        record.and_then(|r| r.window_cause),
        Some(WindowCause::BillingMode)
    );
    // No window: no record unless units are set, and then no stamp.
    let class = input(json!({"TableClass": SIA}));
    assert_eq!(
        TableThroughputRecord::for_request(None, &stored(), &class, None),
        None
    );
    let record =
        TableThroughputRecord::for_request(None, &stored(), &input(pt), None).expect("a record");
    assert_eq!((record.window_until, record.window_cause), (None, None));
}

/// Every first change by every second request, with the texts DynamoDB sent
/// (measured in us-east-1 on 2026-12-24, two tables per row).
#[test]
fn each_pair_gets_the_service_text() {
    let prefix = "Attempt to change a resource which is still in use: ";
    let class = WindowChange::Class {
        class: Some(SIA.to_owned()),
        indexes: Vec::new(),
    };
    let enable = WindowChange::Stream {
        label: LABEL.to_owned(),
        enabled: true,
    };
    let disable = WindowChange::Stream {
        label: LABEL.to_owned(),
        enabled: false,
    };
    let pt = json!({"ProvisionedThroughput": {"ReadCapacityUnits": 7, "WriteCapacityUnits": 7}});
    let tc = json!({"TableClass": SIA});
    let se = json!({"StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}});
    let gsi = json!({"GlobalSecondaryIndexUpdates": [{"Create": {
        "IndexName": "g", "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"},
        "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}}}]});
    let in_class = "when a table class update is in progress. Table: t \
                    TableClassUpdateInProgress: STANDARD_INFREQUENT_ACCESS";
    let rows = [
        (
            &WindowChange::Capacity,
            &pt,
            "Table IOPS are currently being updated. Table: t".to_owned(),
        ),
        (
            &WindowChange::Capacity,
            &tc,
            "Can't update table class while table IOPS are being updated. Table: t".to_owned(),
        ),
        (
            &WindowChange::Capacity,
            &se,
            "Can't enable or disable stream while table IOPS are being updated. Table: t"
                .to_owned(),
        ),
        (
            &WindowChange::Capacity,
            &gsi,
            "Can't create or delete indexes while table IOPS are being updated. Table: t"
                .to_owned(),
        ),
        (&class, &pt, format!("Can't change table IOPS {in_class}")),
        (&class, &tc, format!("Can't update table class {in_class}")),
        (
            &class,
            &se,
            format!("Can't change stream status {in_class}"),
        ),
        (
            &class,
            &gsi,
            format!("Can't create or delete an index {in_class}"),
        ),
        (
            &enable,
            &pt,
            format!(
                "Can't change table IOPS when stream status is being updated. Table: t Stream: {LABEL} Operation: ENABLE"
            ),
        ),
        (
            &enable,
            &tc,
            format!(
                "Can't update table class when stream status is being updated. Table: t Stream: {LABEL} Operation: ENABLE"
            ),
        ),
        (
            &enable,
            &se,
            format!(
                "A stream status change is currently in progress. Table: t Stream: {LABEL} Operation: ENABLE"
            ),
        ),
        (
            &enable,
            &gsi,
            format!(
                "Can't create or delete an index when stream status is being updated. Table: t Stream: {LABEL} Operation: ENABLE"
            ),
        ),
        (
            &disable,
            &pt,
            format!(
                "Can't change table IOPS when stream status is being updated. Table: t Stream: {LABEL} Operation: DISABLE"
            ),
        ),
        (
            &disable,
            &tc,
            format!(
                "Can't update table class when stream status is being updated. Table: t Stream: {LABEL} Operation: DISABLE"
            ),
        ),
        (
            &disable,
            &se,
            format!(
                "A stream status change is currently in progress. Table: t Stream: {LABEL} Operation: DISABLE"
            ),
        ),
        (
            &disable,
            &gsi,
            format!(
                "Can't create or delete an index when stream status is being updated. Table: t Stream: {LABEL} Operation: DISABLE"
            ),
        ),
    ];
    let switch = WindowChange::Switch {
        indexes: Vec::new(),
    };
    for (change, members, want) in rows {
        let got = text(refuse_update_in_window(
            &input(members.clone()),
            &stored(),
            change,
        ));
        assert_eq!(got, Some(format!("{prefix}{want}")), "{change:?} {members}");
        // A billing switch gets the texts of a units change.
        if *change == WindowChange::Capacity {
            let got = text(refuse_update_in_window(
                &input(members.clone()),
                &stored(),
                &switch,
            ));
            assert_eq!(got, Some(format!("{prefix}{want}")), "switch {members}");
        }
    }
    for change in [&WindowChange::Capacity, &class, &enable] {
        let dp = input(json!({"DeletionProtectionEnabled": false}));
        assert_eq!(text(refuse_update_in_window(&dp, &stored(), change)), None);
        // Units equal to the stored ones get the text of any other units
        // (measured 2026-12-24: PT 6/6 then 6/6, and then 5/5).
        let same = input(
            json!({"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
        );
        let other = refuse_update_in_window(&input(pt.clone()), &stored(), change);
        assert!(other.is_some());
        assert_eq!(
            text(refuse_update_in_window(&same, &stored(), change)),
            text(other)
        );
    }
    let in_update = format!("{prefix}Table: t is in the process of being updated.");
    let in_stream = format!("{prefix}Cannot delete table while stream is being enabled/disabled.");
    let in_indexes = format!(
        "{prefix}Cannot delete table while indexes are being created, updated, or deleted."
    );
    let class_gsi = WindowChange::Class {
        class: Some(SIA.to_owned()),
        indexes: gi1(),
    };
    let switch_gsi = WindowChange::Switch { indexes: gi1() };
    for (change, want) in [
        (&WindowChange::Capacity, &in_update),
        (&class, &in_update),
        (&switch, &in_update),
        (&class_gsi, &in_indexes),
        (&switch_gsi, &in_indexes),
        (&enable, &in_stream),
        (&disable, &in_stream),
    ] {
        assert_eq!(
            text(Some(refuse_delete_in_window("t", change))).as_ref(),
            Some(want)
        );
    }
}

/// On a table with GSI `gi1`, a class change or a billing switch updates
/// `gi1` too: a GSI `Update` or `Delete` of it gets the index text, and a GSI
/// `Create` keeps the text of the change. A units change or a stream change
/// leaves `gi1` alone.
#[test]
fn a_class_change_or_a_switch_updates_the_gsis() {
    let prefix = "Attempt to change a resource which is still in use: ";
    let delete = json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gi1"}}]});
    let update = json!({"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "gi1",
        "ProvisionedThroughput": {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}}}]});
    let other = json!({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gi2"}}]});
    let create = json!({"GlobalSecondaryIndexUpdates": [{"Create": {
        "IndexName": "gi2", "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "KEYS_ONLY"},
        "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}}]});
    let busy = format!("{prefix}Index is being updated.  Table: t Index: gi1");
    let class = WindowChange::Class {
        class: Some(SIA.to_owned()),
        indexes: gi1(),
    };
    let switch = WindowChange::Switch { indexes: gi1() };
    let iops = |what: &str| {
        Some(format!(
            "{prefix}Can't create or delete {what} while table IOPS are being updated. Table: t"
        ))
    };
    let in_class = |what: &str| {
        Some(format!(
            "{prefix}Can't create or delete {what} when a table class update is in progress. \
             Table: t TableClassUpdateInProgress: {SIA}"
        ))
    };
    let enable = WindowChange::Stream {
        label: LABEL.to_owned(),
        enabled: true,
    };
    let rows = [
        (&class, &delete, Some(busy.clone())),
        (&class, &update, Some(busy.clone())),
        (&class, &other, in_class("an index")),
        (&class, &create, in_class("an index")),
        (&switch, &delete, Some(busy.clone())),
        (&switch, &update, Some(busy)),
        (&switch, &create, iops("indexes")),
        (&WindowChange::Capacity, &delete, iops("indexes")),
        (&WindowChange::Capacity, &update, None),
        (&enable, &update, None),
    ];
    for (change, members, want) in rows {
        let got = text(refuse_update_in_window(
            &input(members.clone()),
            &stored(),
            change,
        ));
        assert_eq!(got, want, "{change:?} {members}");
    }
}
