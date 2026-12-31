// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A table's stored `provisioned_throughput`, shared by every backend.
//!
//! CreateTable stores the request's two capacity members. UpdateTable stores a
//! [`TableThroughputRecord`], which adds the instant the request raised a unit.
//! A value without that instant reads as never raised, and a reader that knows
//! only the two capacity members ignores the others.

use extenddb_core::types::{
    BillingMode, ProvisionedThroughput, ProvisionedThroughputDescription, UpdateTableInput,
    epoch_seconds_now,
};
use serde::{Deserialize, Serialize};

use super::{StoredCapacity, changes_capacity};

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct TableThroughputRecord {
    #[serde(rename = "ReadCapacityUnits")]
    pub read_capacity_units: i64,
    #[serde(rename = "WriteCapacityUnits")]
    pub write_capacity_units: i64,
    /// Epoch seconds of the last UpdateTable that raised a unit.
    #[serde(
        rename = "LastIncreaseDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_increase_date_time: Option<f64>,
    /// Epoch seconds from which `last_increase_date_time` is not reported.
    #[serde(
        rename = "LastIncreaseReportedUntil",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub reported_until: Option<f64>,
    /// The end of the `UPDATING` window that the request which stored this
    /// record opened, the value it wrote to `status_transition_at`. It names
    /// a capacity change as the change that opened the window (#1091).
    #[serde(
        rename = "WindowUntil",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub window_until: Option<f64>,
    /// The change that opened that window. Absent with `window_until` set is
    /// a units change.
    #[serde(
        rename = "WindowCause",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub window_cause: Option<WindowCause>,
}

/// The change that opened a table's `UPDATING` window, stored with its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WindowCause {
    Units,
    BillingMode,
    TableClass,
    Stream,
}

impl WindowCause {
    /// The change of an UpdateTable `input` on a table stored as `stored`
    /// that opens its window: a billing switch, then a units change, then a
    /// class change, then a stream change. The service's choice between two
    /// such members of one request is not measured.
    #[must_use]
    pub fn of(input: &UpdateTableInput, stored: &StoredCapacity<'_>) -> Option<Self> {
        let switches = input
            .billing_mode
            .is_some_and(|mode| (mode == BillingMode::PayPerRequest) != stored.pay_per_request);
        if switches {
            Some(Self::BillingMode)
        } else if changes_capacity(input, stored) {
            Some(Self::Units)
        } else if input
            .table_class
            .as_deref()
            .is_some_and(|class| class != stored.table_class.unwrap_or("STANDARD"))
        {
            Some(Self::TableClass)
        } else {
            input.stream_specification.as_ref().map(|_| Self::Stream)
        }
    }
}

impl TableThroughputRecord {
    /// The record an UpdateTable that sets `requested` writes over `stored`.
    /// `was_provisioned` is the table's billing mode before the request, and
    /// `updating_until` is the end of the `UPDATING` window the request opens,
    /// the instant the backend writes to `status_transition_at` (`None` when
    /// it writes none).
    ///
    /// Amazon DynamoDB answers a request that raises either unit with
    /// `LastIncreaseDateTime` in whole milliseconds, and every DescribeTable
    /// after it carries one. After a switch from `PAY_PER_REQUEST`, whose
    /// units read as zero, the member is sent only while the table is
    /// `UPDATING` (measured in us-east-1 on 2026-11-14, 2026-11-16 and
    /// 2026-11-19). A request that raises neither unit keeps the stored
    /// instant and the end of its window: after a raise, the service answers
    /// a request that lowers the units with the instant `DescribeTable`
    /// reported before it, and every later `DescribeTable` reports it too
    /// (measured in us-east-1 on 2026-12-18).
    #[must_use]
    pub fn for_update(
        stored: Option<Self>,
        was_provisioned: bool,
        requested: &ProvisionedThroughput,
        updating_until: Option<f64>,
    ) -> Self {
        let before = stored.filter(|_| was_provisioned).unwrap_or_default();
        let raises = requested.read_capacity_units > before.read_capacity_units
            || requested.write_capacity_units > before.write_capacity_units;
        let now = epoch_seconds_now();
        let stamp = Some((now * 1000.0).round() / 1000.0);
        let (last_increase_date_time, reported_until) = match (raises, was_provisioned) {
            (false, _) => (before.last_increase_date_time, before.reported_until),
            (true, true) => (stamp, None),
            (true, false) => (stamp, Some(updating_until.unwrap_or(now))),
        };
        Self {
            read_capacity_units: requested.read_capacity_units,
            write_capacity_units: requested.write_capacity_units,
            last_increase_date_time,
            reported_until,
            window_until: updating_until,
            window_cause: None,
        }
    }

    /// The record an UpdateTable `input` writes over `stored` on a table
    /// stored as `capacity`, or `None` when it writes none. `updating_until`
    /// is the end of the window the request opens. A request that opens a
    /// window stores its end and its cause here, also when it sets no units,
    /// so the window is named by what opened it (#1091). Readers of the
    /// column ignore both members, so this needs no catalog migration.
    #[must_use]
    pub fn for_request(
        stored: Option<Self>,
        capacity: &StoredCapacity<'_>,
        input: &UpdateTableInput,
        updating_until: Option<f64>,
    ) -> Option<Self> {
        let cause = updating_until.and_then(|_| WindowCause::of(input, capacity));
        let record = match &input.provisioned_throughput {
            Some(pt) => Self::for_update(stored, !capacity.pay_per_request, pt, updating_until),
            None if cause.is_some() => Self {
                window_until: updating_until,
                ..stored.unwrap_or_default()
            },
            None => return None,
        };
        Some(Self {
            window_cause: cause,
            ..record
        })
    }

    /// The `ProvisionedThroughput` a description of the table reports at
    /// `now`, in epoch seconds.
    #[must_use]
    pub fn description(self, now: f64) -> ProvisionedThroughputDescription {
        ProvisionedThroughputDescription {
            read_capacity_units: self.read_capacity_units,
            write_capacity_units: self.write_capacity_units,
            last_increase_date_time: self
                .last_increase_date_time
                .filter(|_| self.reported_until.is_none_or(|until| now < until)),
            ..ProvisionedThroughputDescription::default()
        }
    }
}

/// The `ProvisionedThroughput` a description reports now for a table whose
/// stored value is `stored`: all zero when there is none.
#[must_use]
pub fn table_throughput_description(
    stored: Option<TableThroughputRecord>,
) -> ProvisionedThroughputDescription {
    stored
        .map(|record| record.description(epoch_seconds_now()))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_stored_shapes_read() {
        let switched = TableThroughputRecord {
            read_capacity_units: 5,
            write_capacity_units: 7,
            last_increase_date_time: Some(100.0),
            reported_until: Some(105.0),
            window_until: None,
            window_cause: None,
        };
        let created: TableThroughputRecord =
            serde_json::from_str(r#"{"ReadCapacityUnits":5,"WriteCapacityUnits":7}"#)
                .expect("a record");
        assert_eq!(created.last_increase_date_time, None);
        let units: ProvisionedThroughput =
            serde_json::from_str(&serde_json::to_string(&switched).expect("json"))
                .expect("two members");
        assert_eq!(
            (units.read_capacity_units, units.write_capacity_units),
            (5, 7)
        );
    }

    /// After a raise to 9/11, and after a switch from `PAY_PER_REQUEST` to
    /// 9/11: a request that lowers a unit and raises none keeps the instant
    /// and the end of its window, as the stored units do.
    #[test]
    fn a_lowering_after_a_raise_keeps_the_instant() {
        let raised = TableThroughputRecord {
            read_capacity_units: 9,
            write_capacity_units: 11,
            last_increase_date_time: Some(1_794_674_043.024),
            reported_until: None,
            window_until: None,
            window_cause: None,
        };
        let switched = TableThroughputRecord {
            reported_until: Some(1_794_674_044.024),
            ..raised
        };
        for stored in [raised, switched] {
            for units in [(4, 6), (9, 6), (9, 11)] {
                let requested = ProvisionedThroughput {
                    read_capacity_units: units.0,
                    write_capacity_units: units.1,
                };
                assert_eq!(
                    TableThroughputRecord::for_update(Some(stored), true, &requested, None),
                    TableThroughputRecord {
                        read_capacity_units: units.0,
                        write_capacity_units: units.1,
                        ..stored
                    },
                    "{units:?}"
                );
            }
        }
    }
}
