// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The UpdateTable `UPDATING` window (ExtendDB #1093, CB-33).
//!
//! Amazon DynamoDB answers `TableStatus: UPDATING` to an UpdateTable that
//! changes the capacity (`ProvisionedThroughput`, `BillingMode`), the
//! `TableClass` or the stream, and a DescribeTable sent right after reports
//! `UPDATING` too. While a capacity change applies the service refuses another
//! one with `ResourceInUseException` ("Table IOPS are currently being
//! updated"), and it serves everything else.
//!
//! The catalog row keeps the stored status `ACTIVE` and records the window's
//! end in `XStatusTransitionAt` (epoch seconds, an unmodelled `X` key that
//! [`crate::engine`]'s `merge_desc_into_doc` carries over). A description
//! reports `UPDATING` until that instant passes. The refusal is decided from
//! the row the catalog write replaces, so it is atomic with that write's CAS:
//! of capacity changes sent at the same moment, one applies.
//!
//! The window lasts the `control_plane_delay_seconds` setting (default 0.25,
//! the setting's default on the other backends); 0 or less opens none.
//! These are pure functions; the engine does the I/O.

use extenddb_core::types::{BillingMode, TableDescription, TableStatus, UpdateTableInput};
use extenddb_storage::error::StorageError;
use serde_json::Value;

/// The catalog row key that holds the end of the window, in epoch seconds.
pub(crate) const TRANSITION_KEY: &str = "XStatusTransitionAt";

/// The catalog row key that holds the instant of a switch from PAY_PER_REQUEST
/// to PROVISIONED, in epoch seconds. Only a window that the switch opened
/// reports it (see [`reported_increase`]).
pub(crate) const SWITCH_KEY: &str = "XSwitchIncreaseAt";

/// The catalog row key that holds the end of a CREATING window, in epoch
/// seconds. CreateTable writes it with the row, which is stored ACTIVE: the
/// table is REPORTED CREATING (DescribeTable, the data plane, UpdateTable,
/// DeleteTable, CreateBackup) until the instant passes, as the reference
/// backends hold a new table CREATING for `control_plane_delay_seconds`. Nothing
/// has to flip the row afterwards, so no worker or janitor is involved and a
/// crash cannot strand a table in CREATING. A restore target does not carry it:
/// its CREATING is stored and ends with the copy.
pub(crate) const CREATING_KEY: &str = "XCreatingUntil";

/// The settings key of the window's length.
pub(crate) const DELAY_SETTING: &str = "control_plane_delay_seconds";

/// The window's length when the setting is absent or unreadable.
pub(crate) const DEFAULT_DELAY_SECS: f64 = 0.25;

/// The window's length from the stored setting text. A value that is not a
/// finite number of seconds is the default; a negative one is 0 (no window).
pub(crate) fn parse_delay(setting: Option<&str>) -> f64 {
    match setting.and_then(|s| s.trim().parse::<f64>().ok()) {
        Some(v) if v.is_finite() => v.max(0.0),
        _ => DEFAULT_DELAY_SECS,
    }
}

/// The end of the window stored in a catalog row. A value that is not a number
/// is an error, as an unknown stored status is: only a row another program
/// changed has one.
pub(crate) fn transition_at(raw: &Value) -> Result<Option<f64>, StorageError> {
    match raw.get(TRANSITION_KEY) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v.as_f64().map(Some).ok_or_else(|| {
            StorageError::Internal(format!(
                "corrupt table catalog entry: {TRANSITION_KEY} is not a number"
            ))
        }),
    }
}

/// The status a description reports: `UPDATING` for an `ACTIVE` table inside
/// its window at `now`.
pub(crate) fn reported_status(
    stored: TableStatus,
    transition_at: Option<f64>,
    now: f64,
) -> TableStatus {
    match transition_at {
        Some(at) if stored == TableStatus::Active && at > now => TableStatus::Updating,
        _ => stored,
    }
}

/// `ProvisionedThroughput.LastIncreaseDateTime` of a description reported at
/// `now`. Measured on the service (14, 16 and 19 Nov 2026, the upstream test
/// `test_last_increase_date_time_follows_the_measured_answers[switch_to_provisioned]`):
/// a switch from on demand to PROVISIONED answers with the member while the
/// table is `UPDATING` (the UpdateTable answer and a DescribeTable right
/// after) and without it once the table is `ACTIVE` again. Any other
/// description keeps the member it has. The instant is the switch's own: a
/// request that opens a later window without a switch removes the mark
/// ([`stamp_switch`]).
pub(crate) fn reported_increase(
    stored: Option<f64>,
    switched_at: Option<f64>,
    transition_at: Option<f64>,
    now: f64,
) -> Option<f64> {
    match (switched_at, transition_at) {
        (Some(at), Some(end)) if end > now => Some(at),
        _ => stored,
    }
}

/// The instant of the switch stored in a catalog row.
pub(crate) fn switched_at(raw: &Value) -> Option<f64> {
    raw.get(SWITCH_KEY).and_then(Value::as_f64)
}

/// Whether an UpdateTable moves a table described as `stored` from on demand
/// to provisioned units.
///
/// Only the `upstream-main` build marks a switch: the measured answer is
/// checked by ExtendDB main's `test_update_table_status.py` (`deaa7f55`); the
/// default build's pinned suites (`7b828b0`) do not ask for it, so its answers
/// stay as they were.
pub(crate) fn switches_to_provisioned(input: &UpdateTableInput, stored: &TableDescription) -> bool {
    stored_pay_per_request(stored)
        && input.provisioned_throughput.is_some()
        && input.billing_mode != Some(BillingMode::PayPerRequest)
}

/// Whether the row is inside its CREATING window at `now`. An unreadable value
/// is no window: the row is served as ACTIVE, as it is stored.
pub(crate) fn creating_open(raw: &Value, now: f64) -> bool {
    raw.get(CREATING_KEY)
        .and_then(Value::as_f64)
        .is_some_and(|until| until > now)
}

/// The description of a table inside its CREATING window as DescribeTable and
/// CreateTable answer it: the table and every GSI created with it CREATING (a
/// GSI created with its table has the status of the table, measured in
/// us-east-1, 2026-12-18).
pub(crate) fn report_creating(desc: &mut TableDescription) {
    desc.table_status = TableStatus::Creating;
    for g in desc.global_secondary_indexes.iter_mut().flatten() {
        g.index_status = "CREATING".to_string();
    }
}

/// Whether the row is inside a window at `now`.
pub(crate) fn window_open(raw: &Value, now: f64) -> Result<bool, StorageError> {
    Ok(transition_at(raw)?.is_some_and(|at| at > now))
}

fn stored_pay_per_request(stored: &TableDescription) -> bool {
    stored
        .billing_mode_summary
        .as_ref()
        .map(|b| b.billing_mode)
        .unwrap_or(BillingMode::PayPerRequest)
        == BillingMode::PayPerRequest
}

/// Whether an UpdateTable changes the billing mode or the units of a table
/// described as `stored`: a `BillingMode` other than the stored one, or units
/// other than the stored ones.
pub(crate) fn changes_capacity(input: &UpdateTableInput, stored: &TableDescription) -> bool {
    let ppr = stored_pay_per_request(stored);
    let units = (
        stored.provisioned_throughput.read_capacity_units,
        stored.provisioned_throughput.write_capacity_units,
    );
    input
        .billing_mode
        .is_some_and(|m| (m == BillingMode::PayPerRequest) != ppr)
        || input
            .provisioned_throughput
            .as_ref()
            .is_some_and(|tp| (tp.read_capacity_units, tp.write_capacity_units) != units)
}

/// Whether an UpdateTable opens a window on a table described as `stored`: it
/// changes the capacity, sets a `TableClass` other than the stored one, or
/// names a stream. A member equal to the stored value opens none, as before
/// windows existed (DynamoDB refuses units equal to the table's own; its
/// answer to the other two is not measured).
pub(crate) fn enters_updating(input: &UpdateTableInput, stored: &TableDescription) -> bool {
    let stored_class = stored
        .table_class_summary
        .as_ref()
        .and_then(|v| v.get("TableClass"))
        .and_then(Value::as_str)
        .unwrap_or("STANDARD");
    changes_capacity(input, stored)
        || input
            .table_class
            .as_deref()
            .is_some_and(|c| c != stored_class)
        || input.stream_specification.is_some()
}

/// The refusal of a capacity change inside a window, with the service's text.
/// `IndexesInUse` maps to `ResourceInUseException` verbatim.
pub(crate) fn capacity_change_in_window(table_name: &str) -> StorageError {
    StorageError::IndexesInUse(format!(
        "Attempt to change a resource which is still in use: Table IOPS are currently \
         being updated. Table: {table_name}"
    ))
}

/// The refusal, or `Ok`, for `input` against the catalog row `raw` that the
/// write will replace. Called on the row the CAS is taken on.
pub(crate) fn check_capacity_change(
    raw: &Value,
    stored: &TableDescription,
    input: &UpdateTableInput,
    now: f64,
) -> Result<(), StorageError> {
    if changes_capacity(input, stored) && window_open(raw, now)? {
        return Err(capacity_change_in_window(&stored.table_name));
    }
    Ok(())
}

/// Stamp the end of the window `until` on the document to write, keeping a
/// later end that is already stored (a request that opens a window inside
/// another one does not shorten it).
pub(crate) fn stamp(doc: &mut Value, raw: &Value, until: f64) {
    let existing = transition_at(raw).ok().flatten().unwrap_or(0.0);
    if let Some(o) = doc.as_object_mut() {
        o.insert(
            TRANSITION_KEY.to_string(),
            serde_json::json!(until.max(existing)),
        );
    }
}

/// Record, on the document a window-opening request writes, whether the
/// request is a switch to PROVISIONED (`now` is its instant). A request that is
/// not one removes the mark unless the window of an earlier switch is still
/// open on `raw`, which that window keeps reporting.
pub(crate) fn stamp_switch(doc: &mut Value, raw: &Value, switching: bool, now: f64) {
    let Some(o) = doc.as_object_mut() else { return };
    if switching {
        o.insert(SWITCH_KEY.to_string(), serde_json::json!(now));
    } else if !window_open(raw, now).unwrap_or(false) {
        o.remove(SWITCH_KEY);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn input(members: Value) -> UpdateTableInput {
        let mut body = members;
        body["TableName"] = json!("t");
        serde_json::from_value(body).expect("input")
    }

    fn table(ppr: bool, r: i64, w: i64, class: Option<&str>) -> TableDescription {
        let mut d = TableDescription {
            table_name: "t".into(),
            table_status: TableStatus::Active,
            ..Default::default()
        };
        d.billing_mode_summary = Some(extenddb_core::types::BillingModeSummary {
            billing_mode: if ppr {
                BillingMode::PayPerRequest
            } else {
                BillingMode::Provisioned
            },
            last_update_to_pay_per_request_date_time: None,
        });
        d.provisioned_throughput.read_capacity_units = r;
        d.provisioned_throughput.write_capacity_units = w;
        d.table_class_summary = class.map(|c| json!({ "TableClass": c }));
        d
    }

    fn units(r: i64, w: i64) -> Value {
        json!({"ProvisionedThroughput": {"ReadCapacityUnits": r, "WriteCapacityUnits": w}})
    }

    #[test]
    fn a_member_equal_to_the_stored_value_opens_no_window() {
        let p55 = table(false, 5, 5, None);
        let od = table(true, 0, 0, None);
        let ppr = json!({"BillingMode": "PAY_PER_REQUEST"});
        let cases: Vec<(&TableDescription, Value, bool, bool)> = vec![
            (&p55, units(5, 5), false, false),
            (&p55, units(5, 6), true, true),
            (&p55, units(6, 5), true, true),
            (&p55, ppr.clone(), true, true),
            (&od, ppr, false, false),
            (
                &od,
                json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}}),
                true,
                true,
            ),
            (&p55, json!({"TableClass": "STANDARD"}), false, false),
            (
                &p55,
                json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
                false,
                true,
            ),
            (
                &p55,
                json!({"StreamSpecification": {"StreamEnabled": false}}),
                false,
                true,
            ),
            (
                &p55,
                json!({"DeletionProtectionEnabled": true}),
                false,
                false,
            ),
        ];
        for (stored, members, capacity, window) in cases {
            let i = input(members.clone());
            assert_eq!(
                changes_capacity(&i, stored),
                capacity,
                "{members}: capacity"
            );
            assert_eq!(enters_updating(&i, stored), window, "{members}: window");
        }
        // A stored STANDARD class equals a STANDARD request.
        let named = table(false, 5, 5, Some("STANDARD"));
        assert!(!enters_updating(
            &input(json!({"TableClass": "STANDARD"})),
            &named
        ));
    }

    #[test]
    fn the_stored_end_decides_the_reported_status() {
        let a = TableStatus::Active;
        assert_eq!(reported_status(a, Some(10.0), 9.0), TableStatus::Updating);
        assert_eq!(reported_status(a, Some(10.0), 10.0), a);
        assert_eq!(reported_status(a, None, 9.0), a);
        // Only an ACTIVE table is reported UPDATING.
        assert_eq!(
            reported_status(TableStatus::Creating, Some(10.0), 9.0),
            TableStatus::Creating
        );
    }

    #[test]
    fn a_capacity_change_inside_the_window_is_refused_and_others_are_served() {
        let t = table(false, 5, 5, None);
        let row = json!({ TRANSITION_KEY: 100.0 });
        let err = check_capacity_change(&row, &t, &input(units(9, 9)), 99.0).unwrap_err();
        assert!(matches!(&err, StorageError::IndexesInUse(m)
            if m == "Attempt to change a resource which is still in use: Table IOPS are \
                     currently being updated. Table: t"));
        // Equal units, a deletion-protection change and a table class change are served.
        for ok in [
            units(5, 5),
            json!({"DeletionProtectionEnabled": true}),
            json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        ] {
            assert!(check_capacity_change(&row, &t, &input(ok), 99.0).is_ok());
        }
        // After the window, and on a row with none, the change applies.
        assert!(check_capacity_change(&row, &t, &input(units(9, 9)), 100.0).is_ok());
        assert!(check_capacity_change(&json!({}), &t, &input(units(9, 9)), 99.0).is_ok());
    }

    #[test]
    fn an_unreadable_end_is_an_error_not_an_open_window() {
        let row = json!({ TRANSITION_KEY: "soon" });
        assert!(matches!(
            transition_at(&row),
            Err(StorageError::Internal(_))
        ));
        assert_eq!(
            transition_at(&json!({ TRANSITION_KEY: null })).unwrap(),
            None
        );
    }

    #[test]
    fn a_creating_window_is_open_until_its_end() {
        let row = json!({ CREATING_KEY: 100.0 });
        assert!(creating_open(&row, 99.9));
        assert!(!creating_open(&row, 100.0));
        assert!(!creating_open(&json!({}), 0.0));
        assert!(!creating_open(&json!({ CREATING_KEY: "soon" }), 0.0));
        assert!(!creating_open(&json!({ CREATING_KEY: null }), 0.0));
    }

    #[test]
    fn a_creating_table_reports_itself_and_its_gsis_creating() {
        let key = json!([{"AttributeName": "pk", "KeyType": "HASH"}]);
        let mut d: TableDescription = serde_json::from_value(json!({
            "TableName": "t", "TableStatus": "ACTIVE", "KeySchema": key,
            "TableSizeBytes": 0, "ItemCount": 0, "TableArn": "arn", "TableId": "id",
            "AttributeDefinitions": [], "CreationDateTime": 0.0, "DeletionProtectionEnabled": false,
            "ProvisionedThroughput": {"NumberOfDecreasesToday": 0, "ReadCapacityUnits": 0, "WriteCapacityUnits": 0},
            "GlobalSecondaryIndexes": [{
                "IndexName": "g", "IndexStatus": "ACTIVE", "KeySchema": key,
                "Projection": {"ProjectionType": "ALL"},
                "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "arn"
            }]
        }))
        .unwrap();
        report_creating(&mut d);
        assert_eq!(d.table_status, TableStatus::Creating);
        assert_eq!(
            d.global_secondary_indexes.unwrap()[0].index_status,
            "CREATING"
        );
    }

    #[test]
    fn the_delay_setting_parses_with_a_default() {
        assert_eq!(parse_delay(None), 0.25);
        assert_eq!(parse_delay(Some("0.05")), 0.05);
        assert_eq!(parse_delay(Some(" 2 ")), 2.0);
        assert_eq!(parse_delay(Some("0")), 0.0);
        assert_eq!(parse_delay(Some("-1")), 0.0);
        assert_eq!(parse_delay(Some("abc")), 0.25);
        assert_eq!(parse_delay(Some("NaN")), 0.25);
    }

    #[test]
    fn stamping_keeps_a_later_stored_end() {
        let raw = json!({ TRANSITION_KEY: 50.0 });
        let mut doc = json!({});
        stamp(&mut doc, &raw, 40.0);
        assert_eq!(doc[TRANSITION_KEY], json!(50.0));
        stamp(&mut doc, &raw, 60.0);
        assert_eq!(doc[TRANSITION_KEY], json!(60.0));
    }

    #[test]
    fn a_switch_to_provisioned_reports_its_date_only_while_updating() {
        // The upstream test's measured row: with the member while UPDATING, none once ACTIVE.
        assert_eq!(
            reported_increase(None, Some(5.0), Some(10.0), 9.0),
            Some(5.0)
        );
        assert_eq!(reported_increase(None, Some(5.0), Some(10.0), 10.0), None);
        // No switch on record: the description keeps its own member.
        assert_eq!(
            reported_increase(Some(3.0), None, Some(10.0), 9.0),
            Some(3.0)
        );
        assert_eq!(reported_increase(None, Some(5.0), None, 9.0), None);
    }

    #[test]
    fn only_a_switch_from_on_demand_with_units_is_a_switch() {
        let od = table(true, 0, 0, None);
        let p55 = table(false, 5, 5, None);
        let sw = input(
            json!({"BillingMode": "PROVISIONED", "ProvisionedThroughput":
            {"ReadCapacityUnits": 5, "WriteCapacityUnits": 7}}),
        );
        assert!(switches_to_provisioned(&sw, &od));
        assert!(!switches_to_provisioned(&sw, &p55));
        assert!(!switches_to_provisioned(
            &input(json!({"TableClass": "STANDARD_INFREQUENT_ACCESS"})),
            &od
        ));
    }

    #[test]
    fn the_switch_mark_follows_the_request_that_opens_a_window() {
        let mut raw = json!({SWITCH_KEY: 5.0, TRANSITION_KEY: 10.0});
        // A later window opened inside the switch's own keeps the mark.
        let mut doc = raw.clone();
        stamp_switch(&mut doc, &raw, false, 9.0);
        assert_eq!(switched_at(&doc), Some(5.0));
        // Once that window is over, a window without a switch removes it.
        let mut doc = raw.clone();
        stamp_switch(&mut doc, &raw, false, 11.0);
        assert_eq!(switched_at(&doc), None);
        // A switch writes its own instant.
        raw[TRANSITION_KEY] = json!(1.0);
        let mut doc = raw.clone();
        stamp_switch(&mut doc, &raw, true, 20.0);
        assert_eq!(switched_at(&doc), Some(20.0));
    }
}
