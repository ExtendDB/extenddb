// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A table's stored `provisioned_throughput`, shared by every backend.
//!
//! CreateTable stores the request's two capacity members. UpdateTable stores a
//! [`TableThroughputRecord`], which adds the instant the request raised a unit,
//! the instant it lowered one and the count of decreases on the current UTC
//! day. A value without those members reads as never raised and never lowered,
//! and a reader that knows only the two capacity members ignores the others.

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
    /// Epoch seconds of the last UpdateTable that lowered a unit.
    #[serde(
        rename = "LastDecreaseDateTime",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub last_decrease_date_time: Option<f64>,
    /// Decreases counted on the UTC day `decreases_day`.
    #[serde(rename = "DecreasesToday", default, skip_serializing_if = "is_zero")]
    pub decreases_today: i64,
    /// Whole days since the epoch of the day `decreases_today` counts.
    #[serde(rename = "DecreasesDay", default, skip_serializing_if = "is_zero")]
    pub decreases_day: i64,
    /// Epoch seconds from which the latest decrease is counted in
    /// `NumberOfDecreasesToday`: the end of the `UPDATING` window it opened.
    #[serde(
        rename = "DecreaseCountedFrom",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub decrease_counted_from: Option<f64>,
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

fn is_zero(n: &i64) -> bool {
    *n == 0
}

fn utc_day(epoch_seconds: f64) -> i64 {
    (epoch_seconds / 86_400.0).floor() as i64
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
    ///
    /// A request that lowers either unit, from a provisioned table, sets
    /// `LastDecreaseDateTime` to the request instant and counts one decrease,
    /// also when it raises the other unit. The count is reported once the
    /// window ends, and a request that lowers nothing keeps both (measured in
    /// us-east-1 on 2026-12-24, three decreases on one table). A switch to
    /// `PAY_PER_REQUEST` and back keeps the instant and the count.
    #[must_use]
    pub fn for_update(
        stored: Option<Self>,
        was_provisioned: bool,
        requested: &ProvisionedThroughput,
        updating_until: Option<f64>,
    ) -> Self {
        Self::for_update_at(
            stored,
            was_provisioned,
            requested,
            updating_until,
            epoch_seconds_now(),
        )
    }

    /// [`Self::for_update`] for a request sent at `now`, epoch seconds.
    #[must_use]
    pub fn for_update_at(
        stored: Option<Self>,
        was_provisioned: bool,
        requested: &ProvisionedThroughput,
        updating_until: Option<f64>,
        now: f64,
    ) -> Self {
        let before = stored.filter(|_| was_provisioned).unwrap_or_default();
        // The decrease members outlive a switch to and from `PAY_PER_REQUEST`.
        let decreased = stored.unwrap_or_default();
        let raises = requested.read_capacity_units > before.read_capacity_units
            || requested.write_capacity_units > before.write_capacity_units;
        let stamp = Some((now * 1000.0).round() / 1000.0);
        let lowers = requested.read_capacity_units < before.read_capacity_units
            || requested.write_capacity_units < before.write_capacity_units;
        let (last_increase_date_time, reported_until) = match (raises, was_provisioned) {
            (false, _) => (before.last_increase_date_time, before.reported_until),
            (true, true) => (stamp, None),
            (true, false) => (stamp, Some(updating_until.unwrap_or(now))),
        };
        let (last_decrease_date_time, decreases_today, decreases_day, decrease_counted_from) =
            if lowers {
                let day = utc_day(now);
                let counted = if decreased.decreases_day == day {
                    decreased.decreases_today
                } else {
                    0
                };
                (stamp, counted + 1, day, Some(updating_until.unwrap_or(now)))
            } else {
                (
                    decreased.last_decrease_date_time,
                    decreased.decreases_today,
                    decreased.decreases_day,
                    decreased.decrease_counted_from,
                )
            };
        Self {
            read_capacity_units: requested.read_capacity_units,
            write_capacity_units: requested.write_capacity_units,
            last_increase_date_time,
            reported_until,
            window_until: updating_until,
            window_cause: None,
            last_decrease_date_time,
            decreases_today,
            decreases_day,
            decrease_counted_from,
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
            last_decrease_date_time: self.last_decrease_date_time,
            number_of_decreases_today: if utc_day(now) == self.decreases_day {
                let pending = self.decrease_counted_from.is_some_and(|from| now < from);
                self.decreases_today - i64::from(pending)
            } else {
                0
            },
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
            ..TableThroughputRecord::default()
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
            ..TableThroughputRecord::default()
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
                let record =
                    TableThroughputRecord::for_update(Some(stored), true, &requested, None);
                assert_eq!(
                    record,
                    TableThroughputRecord {
                        read_capacity_units: units.0,
                        write_capacity_units: units.1,
                        last_decrease_date_time: record.last_decrease_date_time,
                        decreases_today: record.decreases_today,
                        decreases_day: record.decreases_day,
                        decrease_counted_from: record.decrease_counted_from,
                        ..stored
                    },
                    "{units:?}"
                );
            }
        }
    }

    fn units(read_capacity_units: i64, write_capacity_units: i64) -> ProvisionedThroughput {
        ProvisionedThroughput {
            read_capacity_units,
            write_capacity_units,
        }
    }

    /// Noon UTC on day 20 000. Each test passes its own request instants, so
    /// no run depends on the time of day.
    const NOON: f64 = 20_000.0 * 86_400.0 + 43_200.0;
    const DAY: i64 = 20_000;

    fn update(stored: TableThroughputRecord, to: (i64, i64), now: f64) -> TableThroughputRecord {
        TableThroughputRecord::for_update_at(Some(stored), true, &units(to.0, to.1), None, now)
    }

    fn created(read: i64, write: i64) -> TableThroughputRecord {
        TableThroughputRecord {
            read_capacity_units: read,
            write_capacity_units: write,
            ..TableThroughputRecord::default()
        }
    }

    /// Three decreases on one day count 1, 2 and 3 once each window ends. A
    /// mixed request counts once, a raise keeps the count and the instant, and
    /// a new UTC day starts the count again.
    #[test]
    fn decreases_are_stamped_and_counted_per_day() {
        let first = update(created(5, 7), (4, 6), NOON);
        assert_eq!(first.decreases_today, 1);
        assert_eq!(first.last_decrease_date_time, Some(NOON));
        assert_eq!(first.description(NOON + 1.0).number_of_decreases_today, 1);
        assert_eq!(first.last_increase_date_time, None);
        let second = update(first, (3, 6), NOON + 10.0);
        let mixed = update(second, (9, 2), NOON + 20.0);
        assert_eq!(mixed.decreases_today, 3);
        assert_eq!(mixed.last_increase_date_time, Some(NOON + 20.0));
        let raised = update(mixed, (10, 3), NOON + 30.0);
        assert_eq!(raised.last_decrease_date_time, Some(NOON + 20.0));
        let now = NOON + 31.0;
        assert_eq!(raised.description(now).number_of_decreases_today, 3);
        assert_eq!(
            raised.description(now + 86_400.0).number_of_decreases_today,
            0
        );
        assert_eq!(
            raised.description(now + 86_400.0).last_decrease_date_time,
            raised.last_decrease_date_time
        );
    }

    /// A request that lowers one unit and raises the other reads the clock
    /// once, so the decrease and increase instants are the same number.
    #[test]
    fn a_mixed_request_stamps_both_instants_with_one_reading() {
        let mixed = update(created(5, 7), (9, 2), NOON + 0.0004);
        assert_eq!(mixed.last_decrease_date_time, Some(NOON));
        assert_eq!(mixed.last_increase_date_time, Some(NOON));
    }

    /// While the window a decrease opened lasts, the count leaves it out.
    #[test]
    fn a_decrease_is_counted_when_its_window_ends() {
        let prior = update(created(5, 7), (4, 6), NOON);
        let next = TableThroughputRecord::for_update_at(
            Some(prior),
            true,
            &units(3, 6),
            Some(NOON + 70.0),
            NOON + 10.0,
        );
        assert_eq!(next.description(NOON + 10.0).number_of_decreases_today, 1);
        assert_eq!(next.description(NOON + 71.0).number_of_decreases_today, 2);
        assert!(
            next.description(NOON + 10.0)
                .last_decrease_date_time
                .is_some()
        );
    }

    /// A switch from `PAY_PER_REQUEST` is a raise, never a decrease, also
    /// over a stored record with higher units, and it keeps the instant and
    /// the count of earlier decreases (measured in us-east-1 on 2026-12-24).
    #[test]
    fn a_switch_from_on_demand_is_no_decrease_and_keeps_the_count() {
        let stored = TableThroughputRecord {
            last_decrease_date_time: Some(1.0),
            decreases_today: 2,
            decreases_day: DAY,
            ..created(10, 10)
        };
        let record =
            TableThroughputRecord::for_update_at(Some(stored), false, &units(4, 6), None, NOON);
        assert_eq!(record.last_decrease_date_time, Some(1.0));
        assert_eq!(record.decreases_today, 2);
        let next = update(record, (3, 6), NOON + 5.0);
        assert_eq!(next.decreases_today, 3);
    }

    /// A decrease on a new UTC day starts the count at 1, and a decrease on
    /// the same day adds to it. The day is 86 400 s long and ends at 00:00 UTC.
    #[test]
    fn a_decrease_on_a_new_day_starts_the_count_again() {
        let stored = |day: i64| TableThroughputRecord {
            last_decrease_date_time: Some(1.0),
            decreases_today: 3,
            decreases_day: day,
            ..created(9, 9)
        };
        let same = update(stored(DAY), (8, 9), NOON);
        assert_eq!(same.decreases_today, 4);
        let next = update(stored(DAY - 1), (8, 9), NOON);
        assert_eq!((next.decreases_today, next.decreases_day), (1, DAY));
        assert_eq!(next.last_decrease_date_time, Some(NOON));
        let midnight = DAY as f64 * 86_400.0;
        let before = update(stored(DAY - 1), (8, 9), midnight - 0.5);
        assert_eq!(before.decreases_today, 4);
        let after = update(stored(DAY - 1), (8, 9), midnight);
        assert_eq!(after.decreases_today, 1);
    }

    #[test]
    fn the_count_is_reported_for_one_utc_day() {
        let start = DAY as f64 * 86_400.0;
        let record = TableThroughputRecord {
            last_decrease_date_time: Some(start + 10.0),
            decreases_today: 2,
            decreases_day: DAY,
            ..created(3, 3)
        };
        assert_eq!(record.description(start).number_of_decreases_today, 2);
        assert_eq!(
            record
                .description(start + 86_399.0)
                .number_of_decreases_today,
            2
        );
        assert_eq!(
            record
                .description(start + 86_400.0)
                .number_of_decreases_today,
            0
        );
        assert_eq!(record.description(start - 1.0).number_of_decreases_today, 0);
    }

    /// A later decrease replaces the stored instant.
    #[test]
    fn a_later_decrease_replaces_the_instant() {
        let stored = TableThroughputRecord {
            last_decrease_date_time: Some(1.0),
            decreases_today: 1,
            decreases_day: DAY,
            ..created(5, 7)
        };
        let next = update(stored, (4, 7), NOON);
        assert_eq!(next.last_decrease_date_time, Some(NOON));
    }
}
