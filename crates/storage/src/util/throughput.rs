// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A table's stored `provisioned_throughput`, shared by every backend.
//!
//! CreateTable stores the request's two capacity members. UpdateTable stores a
//! [`TableThroughputRecord`], which adds the instant the request raised a unit.
//! A value without that instant reads as never raised, and a reader that knows
//! only the two capacity members ignores the others.

use extenddb_core::types::{
    ProvisionedThroughput, ProvisionedThroughputDescription, epoch_seconds_now,
};
use serde::{Deserialize, Serialize};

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
    /// Epoch seconds of the end of the `UPDATING` window a raise opened, as the
    /// backend wrote it to `status_transition_at` (#1206). A description
    /// reports it in place of `last_increase_date_time` unless the table is
    /// `UPDATING` in that window.
    #[serde(
        rename = "LastIncreaseSettledAt",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub settled_at: Option<f64>,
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
    /// 2026-11-19). A raise on a `PROVISIONED` table reports the instant of
    /// the request while the table is `UPDATING` and a later instant once it
    /// is `ACTIVE`. The service's instant lies 0.37 s to 2.84 s after the
    /// request and marks the turn to `ACTIVE` (36 raises in us-east-1 on
    /// 2026-12-24 and 2026-12-25); the end of the window is the closest instant ExtendDB
    /// has. A request that raises neither unit keeps the stored
    /// instant and the end of its window: after a raise, the service answers
    /// a request that lowers the units with the instant `DescribeTable`
    /// reported before it, and every later `DescribeTable` reports it too
    /// (measured in us-east-1 on 2026-12-18).
    ///
    /// `now` is the instant of the request, in epoch seconds, read once by the
    /// backend on the clock that also starts the window, so the instant the
    /// raise stamps and the end of its window never come from two readings
    /// (#1206).
    #[must_use]
    pub fn for_update(
        stored: Option<Self>,
        was_provisioned: bool,
        requested: &ProvisionedThroughput,
        now: f64,
        updating_until: Option<f64>,
    ) -> Self {
        let before = stored.filter(|_| was_provisioned).unwrap_or_default();
        let raises = requested.read_capacity_units > before.read_capacity_units
            || requested.write_capacity_units > before.write_capacity_units;
        let stamp = Some((now * 1000.0).round() / 1000.0);
        let (last_increase_date_time, reported_until, settled_at) = match (raises, was_provisioned)
        {
            // A window that has ended is folded into the instant, so the
            // UPDATING answer of a new window reports the instant the table
            // reported before the request.
            (false, _) => match (before.last_increase_date_time, before.settled_at) {
                (Some(at), Some(settled)) if settled <= now => (
                    Some((settled.max(at) * 1000.0).round() / 1000.0),
                    before.reported_until,
                    None,
                ),
                _ => (
                    before.last_increase_date_time,
                    before.reported_until,
                    before.settled_at,
                ),
            },
            (true, true) => (stamp, None, updating_until),
            (true, false) => (stamp, Some(updating_until.unwrap_or(now)), None),
        };
        Self {
            read_capacity_units: requested.read_capacity_units,
            write_capacity_units: requested.write_capacity_units,
            last_increase_date_time,
            reported_until,
            settled_at,
        }
    }

    /// The `ProvisionedThroughput` a description of the table reports at
    /// `now`, in epoch seconds. `window` is the `status_transition_at`, in
    /// epoch seconds, of a table whose reported status is `UPDATING`, and
    /// `None` for any other status. The instant follows that status and no
    /// second clock reading, so the two never disagree at the window's edge.
    #[must_use]
    pub fn description(self, now: f64, window: Option<f64>) -> ProvisionedThroughputDescription {
        ProvisionedThroughputDescription {
            read_capacity_units: self.read_capacity_units,
            write_capacity_units: self.write_capacity_units,
            last_increase_date_time: self
                .last_increase_date_time
                .filter(|_| self.reported_until.is_none_or(|until| now < until))
                .map(|at| match self.settled_at {
                    Some(settled) if window.is_none() => {
                        (settled.max(at) * 1000.0).round() / 1000.0
                    }
                    _ => at,
                }),
            ..ProvisionedThroughputDescription::default()
        }
    }
}

/// The `ProvisionedThroughput` a description reports now for a table whose
/// stored value is `stored`: all zero when there is none.
#[must_use]
pub fn table_throughput_description(
    stored: Option<TableThroughputRecord>,
    window: Option<f64>,
) -> ProvisionedThroughputDescription {
    stored
        .map(|record| record.description(epoch_seconds_now(), window))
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
            settled_at: None,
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
    /// and the end of its window (still open here), as the stored units do.
    #[test]
    fn a_lowering_after_a_raise_keeps_the_instant() {
        let now = epoch_seconds_now();
        let raised = TableThroughputRecord {
            read_capacity_units: 9,
            write_capacity_units: 11,
            last_increase_date_time: Some(now),
            reported_until: None,
            settled_at: Some(now + 3600.0),
        };
        let switched = TableThroughputRecord {
            reported_until: Some(now + 3600.0),
            settled_at: None,
            ..raised
        };
        for stored in [raised, switched] {
            for units in [(4, 6), (9, 6), (9, 11)] {
                let requested = ProvisionedThroughput {
                    read_capacity_units: units.0,
                    write_capacity_units: units.1,
                };
                assert_eq!(
                    TableThroughputRecord::for_update(Some(stored), true, &requested, now, None,),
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

    fn raise(
        stored: Option<TableThroughputRecord>,
        units: (i64, i64),
        now: f64,
        until: f64,
    ) -> TableThroughputRecord {
        TableThroughputRecord::for_update(
            stored,
            true,
            &ProvisionedThroughput {
                read_capacity_units: units.0,
                write_capacity_units: units.1,
            },
            now,
            Some(until),
        )
    }

    /// The instant follows the reported status: the request instant while
    /// the table is `UPDATING` in any window, the window end
    /// otherwise, whatever the clock reads. The window end is not rounded
    /// when stored, so a status and an instant read at the same edge agree.
    #[test]
    fn the_instant_follows_the_reported_status() {
        let now = epoch_seconds_now();
        let until = now + 2.0004;
        let record = raise(None, (9, 11), now, until);
        let stamp = record.last_increase_date_time.expect("the instant");
        assert_eq!(record.settled_at, Some(until));
        let reported =
            |at: f64, window: Option<f64>| record.description(at, window).last_increase_date_time;
        assert_eq!(reported(now, Some(until)), Some(stamp));
        assert_eq!(reported(until + 1.0, Some(until)), Some(stamp));
        assert_eq!(reported(until - 1.0, Some(until + 0.0004)), Some(stamp));
        assert_eq!(
            reported(until - 0.0004, None),
            Some((until * 1000.0).round() / 1000.0)
        );
        assert_eq!(reported(now, None), reported(until + 5.0, None));
        // A later window (a stream or class change inside the raise's window)
        // reports the request instant for as long as the table is UPDATING.
        let later = Some(until + 3.0);
        assert_eq!(reported(now, later), Some(stamp));
        assert_eq!(reported(until - 0.5, later), Some(stamp));
        assert_eq!(reported(until + 1.0, later), Some(stamp));
        assert!(reported(now, None) > Some(stamp));
    }

    /// A lowering after the raise's window has ended keeps the instant the
    /// table reported, in the UPDATING answer of its own window too.
    #[test]
    fn a_lowering_after_the_window_keeps_the_settled_instant() {
        let now = epoch_seconds_now();
        let raised = raise(None, (9, 11), now - 10.0, now - 8.0);
        let lowered = TableThroughputRecord::for_update(
            Some(raised),
            true,
            &ProvisionedThroughput {
                read_capacity_units: 4,
                write_capacity_units: 6,
            },
            now,
            Some(now + 2.0),
        );
        assert_eq!(
            lowered
                .description(now, Some(now + 2.0))
                .last_increase_date_time,
            Some(((now - 8.0) * 1000.0).round() / 1000.0)
        );
    }

    /// A window end before the request instant (the database clock behind
    /// the host's) reports the request instant, never an earlier one.
    #[test]
    fn the_instant_is_never_before_the_request() {
        let now = epoch_seconds_now();
        let record = raise(None, (9, 11), now, now - 5.0);
        let stamp = record.last_increase_date_time.expect("the instant");
        assert_eq!(
            record.description(now, None).last_increase_date_time,
            Some(stamp)
        );
    }

    /// The raise stamps the instant the backend read for the request, not a
    /// second reading of the host clock: on PostgreSQL the window starts on
    /// the database clock, and a stamp from the host clock could land after
    /// the window end (#1206).
    #[test]
    fn the_stamp_is_the_instant_the_backend_passed() {
        let record = raise(None, (9, 11), 1000.0, 1000.25);
        assert_eq!(record.last_increase_date_time, Some(1000.0));
        assert_eq!(record.settled_at, Some(1000.25));
        assert_eq!(
            record.description(1000.5, None).last_increase_date_time,
            Some(1000.25)
        );
    }

    /// A raise that opens no window (a delay of 0) keeps the request instant.
    #[test]
    fn a_raise_without_a_window_keeps_the_request_instant() {
        let record = TableThroughputRecord::for_update(
            None,
            true,
            &ProvisionedThroughput {
                read_capacity_units: 9,
                write_capacity_units: 11,
            },
            epoch_seconds_now(),
            None,
        );
        let stamp = record.last_increase_date_time.expect("the instant");
        assert_eq!(record.settled_at, None);
        assert_eq!(
            record
                .description(stamp + 9.0, None)
                .last_increase_date_time,
            Some(stamp)
        );
    }

    /// A lowering after a raise keeps both instants.
    #[test]
    fn a_lowering_keeps_the_window_end() {
        let now = epoch_seconds_now();
        let record = raise(None, (9, 11), now, now + 2.0);
        let lowered = TableThroughputRecord::for_update(
            Some(record),
            true,
            &ProvisionedThroughput {
                read_capacity_units: 4,
                write_capacity_units: 6,
            },
            now,
            Some(now + 4.0),
        );
        assert_eq!(lowered.settled_at, record.settled_at);
        assert_eq!(
            lowered.description(now + 5.0, None),
            ProvisionedThroughputDescription {
                read_capacity_units: 4,
                write_capacity_units: 6,
                ..record.description(now + 5.0, None)
            }
        );
    }
}
