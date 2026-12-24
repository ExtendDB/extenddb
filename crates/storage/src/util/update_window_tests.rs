// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    StreamChangeStamp, WindowChange, refuse_delete_in_window, refuse_update_in_window,
    window_change,
};
use crate::error::StorageError;
use crate::util::StoredCapacity;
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

fn stream(enabled: bool, changed_at: Option<f64>) -> Option<StreamChangeStamp> {
    Some(StreamChangeStamp {
        enabled,
        changed_at,
    })
}

#[test]
fn the_latest_change_in_the_window_opened_it() {
    let at = |s: i64| Some(format!("[{s}]"));
    #[allow(clippy::cast_possible_truncation)]
    let now = NOW as i64;
    let class = WindowChange::Class(Some(SIA.to_owned()));
    let enable = WindowChange::Stream {
        label: LABEL.to_owned(),
        enabled: true,
    };
    let disable = WindowChange::Stream {
        label: LABEL.to_owned(),
        enabled: false,
    };
    for (updates, spec, want) in [
        (None, None, WindowChange::Capacity),
        (at(now - 1), None, class.clone()),
        (at(now - 9), None, WindowChange::Capacity),
        (None, stream(true, Some(NOW - 1.0)), enable.clone()),
        (None, stream(false, Some(NOW - 1.0)), disable),
        (None, stream(true, Some(NOW - 6.0)), WindowChange::Capacity),
        // Stored before #1091: no ChangedAt.
        (None, stream(true, None), WindowChange::Capacity),
        (at(now - 9), stream(true, Some(NOW - 1.0)), enable),
        (at(now - 1), stream(true, Some(NOW - 3.0)), class.clone()),
        (
            at(now - 3),
            stream(true, Some(NOW - 1.0)),
            WindowChange::Stream {
                label: LABEL.to_owned(),
                enabled: true,
            },
        ),
    ] {
        let got = window_change(updates.as_deref(), Some(SIA), spec, Some(LABEL), NOW, 5.0)
            .expect("a change");
        assert_eq!(got, want, "{updates:?} {spec:?}");
    }
    assert!(matches!(
        window_change(Some("{"), None, None, None, NOW, 5.0),
        Err(StorageError::Internal(_))
    ));
}

/// Every first change by every second request, with the texts DynamoDB sent
/// (measured in us-east-1 on 2026-12-24, two tables per row).
#[test]
fn each_pair_gets_the_service_text() {
    let prefix = "Attempt to change a resource which is still in use: ";
    let class = WindowChange::Class(Some(SIA.to_owned()));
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
    ];
    for (change, members, want) in rows {
        let got = text(refuse_update_in_window(
            &input(members.clone()),
            &stored(),
            change,
        ));
        assert_eq!(got, Some(format!("{prefix}{want}")), "{change:?} {members}");
    }
    for change in [&WindowChange::Capacity, &class, &enable] {
        let dp = input(json!({"DeletionProtectionEnabled": false}));
        assert_eq!(text(refuse_update_in_window(&dp, &stored(), change)), None);
        // Units equal to the stored ones change no capacity.
        let same = input(
            json!({"ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
        );
        assert_eq!(
            text(refuse_update_in_window(&same, &stored(), change)),
            None
        );
    }
    let in_update = format!("{prefix}Table: t is in the process of being updated.");
    let in_stream = format!("{prefix}Cannot delete table while stream is being enabled/disabled.");
    for (change, want) in [
        (&WindowChange::Capacity, &in_update),
        (&class, &in_update),
        (&enable, &in_stream),
        (&disable, &in_stream),
    ] {
        assert_eq!(
            text(Some(refuse_delete_in_window("t", change))).as_ref(),
            Some(want)
        );
    }
}

#[test]
fn a_stored_specification_carries_its_change_time() {
    let stored = super::StoredStreamSpecification {
        specification: serde_json::from_value(
            json!({"StreamEnabled": false, "StreamViewType": "NEW_IMAGE"}),
        )
        .expect("a specification"),
        changed_at: NOW,
    };
    let value = serde_json::to_value(&stored).expect("json");
    assert_eq!(
        value,
        json!({"StreamEnabled": false, "StreamViewType": "NEW_IMAGE", "ChangedAt": NOW})
    );
    let spec: extenddb_core::types::StreamSpecification =
        serde_json::from_value(value.clone()).expect("readers ignore ChangedAt");
    assert!(!spec.stream_enabled);
    let stamp: StreamChangeStamp = serde_json::from_value(value).expect("a stamp");
    assert_eq!((stamp.enabled, stamp.changed_at), (false, Some(NOW)));
}
