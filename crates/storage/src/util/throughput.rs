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
        let before = stored.filter(|_| was_provisioned).unwrap_or_default();
        // The decrease members outlive a switch to and from `PAY_PER_REQUEST`.
        let decreased = stored.unwrap_or_default();
        let raises = requested.read_capacity_units > before.read_capacity_units
            || requested.write_capacity_units > before.write_capacity_units;
        let now = epoch_seconds_now();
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
            last_decrease_date_time,
            decreases_today,
            decreases_day,
            decrease_counted_from,
        }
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

    /// Three decreases on one day count 1, 2 and 3 once each window ends. A
    /// mixed request counts once, a raise keeps the count and the instant, and
    /// a new UTC day starts the count again.
    #[test]
    fn decreases_are_stamped_and_counted_per_day() {
        let created = TableThroughputRecord {
            read_capacity_units: 5,
            write_capacity_units: 7,
            ..TableThroughputRecord::default()
        };
        let first = TableThroughputRecord::for_update(Some(created), true, &units(4, 6), None);
        assert_eq!(first.decreases_today, 1);
        assert!(first.last_decrease_date_time.is_some());
        assert_eq!(
            first
                .description(epoch_seconds_now() + 1.0)
                .number_of_decreases_today,
            1
        );
        assert_eq!(first.last_increase_date_time, None);
        let second = TableThroughputRecord::for_update(Some(first), true, &units(3, 6), None);
        let mixed = TableThroughputRecord::for_update(Some(second), true, &units(9, 2), None);
        assert_eq!(mixed.decreases_today, 3);
        assert!(mixed.last_increase_date_time.is_some());
        assert_eq!(mixed.last_decrease_date_time, mixed.last_increase_date_time);
        let raised = TableThroughputRecord::for_update(Some(mixed), true, &units(10, 3), None);
        let now = epoch_seconds_now() + 1.0;
        assert_eq!(
            raised.last_decrease_date_time,
            mixed.last_decrease_date_time
        );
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

    /// While the window a decrease opened lasts, the count leaves it out.
    #[test]
    fn a_decrease_is_counted_when_its_window_ends() {
        let now = epoch_seconds_now();
        let prior = TableThroughputRecord::for_update(
            Some(TableThroughputRecord {
                read_capacity_units: 5,
                write_capacity_units: 7,
                ..TableThroughputRecord::default()
            }),
            true,
            &units(4, 6),
            None,
        );
        let next =
            TableThroughputRecord::for_update(Some(prior), true, &units(3, 6), Some(now + 60.0));
        assert_eq!(next.description(now).number_of_decreases_today, 1);
        assert_eq!(next.description(now + 61.0).number_of_decreases_today, 2);
        assert!(next.description(now).last_decrease_date_time.is_some());
    }

    /// A switch from `PAY_PER_REQUEST` is a raise, never a decrease, also
    /// over a stored record with higher units, and it keeps the instant and
    /// the count of earlier decreases (measured in us-east-1 on 2026-12-24).
    #[test]
    fn a_switch_from_on_demand_is_no_decrease_and_keeps_the_count() {
        let stored = TableThroughputRecord {
            read_capacity_units: 10,
            write_capacity_units: 10,
            last_decrease_date_time: Some(1.0),
            decreases_today: 2,
            decreases_day: utc_day(epoch_seconds_now()),
            ..TableThroughputRecord::default()
        };
        let record = TableThroughputRecord::for_update(Some(stored), false, &units(4, 6), None);
        assert_eq!(record.last_decrease_date_time, Some(1.0));
        assert_eq!(record.decreases_today, 2);
        let next = TableThroughputRecord::for_update(Some(record), true, &units(3, 6), None);
        assert_eq!(next.decreases_today, 3);
    }

    /// A decrease on a new UTC day starts the count at 1, and a decrease on
    /// the same day adds to it. The day is 86 400 s long and ends at 00:00 UTC.
    #[test]
    fn a_decrease_on_a_new_day_starts_the_count_again() {
        let today = utc_day(epoch_seconds_now());
        let stored = |day: i64| TableThroughputRecord {
            read_capacity_units: 9,
            write_capacity_units: 9,
            last_decrease_date_time: Some(1.0),
            decreases_today: 3,
            decreases_day: day,
            ..TableThroughputRecord::default()
        };
        let same = TableThroughputRecord::for_update(Some(stored(today)), true, &units(8, 9), None);
        assert_eq!(same.decreases_today, 4);
        let next =
            TableThroughputRecord::for_update(Some(stored(today - 1)), true, &units(8, 9), None);
        assert_eq!((next.decreases_today, next.decreases_day), (1, today));
        assert_ne!(next.last_decrease_date_time, Some(1.0));
    }

    #[test]
    fn the_count_is_reported_for_one_utc_day() {
        let day = 20_000;
        let start = f64::from(day) * 86_400.0;
        let record = TableThroughputRecord {
            read_capacity_units: 3,
            write_capacity_units: 3,
            last_decrease_date_time: Some(start + 10.0),
            decreases_today: 2,
            decreases_day: i64::from(day),
            ..TableThroughputRecord::default()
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
            read_capacity_units: 5,
            write_capacity_units: 7,
            last_decrease_date_time: Some(1.0),
            decreases_today: 1,
            decreases_day: utc_day(epoch_seconds_now()),
            ..TableThroughputRecord::default()
        };
        let next = TableThroughputRecord::for_update(Some(stored), true, &units(4, 7), None);
        assert!(next.last_decrease_date_time > Some(1.0));
        let mixed = TableThroughputRecord::for_update(Some(stored), true, &units(9, 2), None);
        assert_eq!(mixed.last_decrease_date_time, mixed.last_increase_date_time);
    }
}
