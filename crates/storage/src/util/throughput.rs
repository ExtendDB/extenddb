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
    /// A request that lowers either unit, from a provisioned table, sets
    /// `LastDecreaseDateTime` to the request instant and counts one decrease,
    /// also when it raises the other unit. The count is reported once the
    /// window ends, and a request that lowers nothing keeps both (measured in
    /// us-east-1 on 2026-12-24, three decreases on one table). A switch to
    /// `PAY_PER_REQUEST` and back keeps the instant and the count.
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
        // The decrease members outlive a switch to and from `PAY_PER_REQUEST`.
        let decreased = stored.unwrap_or_default();
        let raises = requested.read_capacity_units > before.read_capacity_units
            || requested.write_capacity_units > before.write_capacity_units;
        let stamp = Some((now * 1000.0).round() / 1000.0);
        let lowers = requested.read_capacity_units < before.read_capacity_units
            || requested.write_capacity_units < before.write_capacity_units;
        let kept = before.folded(now);
        let (last_increase_date_time, reported_until, settled_at) = match (raises, was_provisioned)
        {
            (false, _) => (
                kept.last_increase_date_time,
                kept.reported_until,
                kept.settled_at,
            ),
            (true, true) => (stamp, None, updating_until),
            (true, false) => (stamp, Some(updating_until.unwrap_or(now)), None),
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
            settled_at,
            last_decrease_date_time,
            decreases_today,
            decreases_day,
            decrease_counted_from,
        }
    }

    /// The record with an ended raise window folded into the instant, so the
    /// `UPDATING` answer of a later window reports the instant the table
    /// reported before it. Every UpdateTable that opens a window stores it,
    /// with or without a `ProvisionedThroughput`.
    #[must_use]
    pub fn folded(self, now: f64) -> Self {
        match (self.last_increase_date_time, self.settled_at) {
            (Some(at), Some(settled)) if settled <= now => Self {
                last_increase_date_time: Some((settled.max(at) * 1000.0).round() / 1000.0),
                settled_at: None,
                ..self
            },
            _ => self,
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
        let now = epoch_seconds_now();
        let raised = TableThroughputRecord {
            read_capacity_units: 9,
            write_capacity_units: 11,
            last_increase_date_time: Some(now),
            settled_at: Some(now + 3600.0),
            ..TableThroughputRecord::default()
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
                let record =
                    TableThroughputRecord::for_update(Some(stored), true, &requested, now, None);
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
        TableThroughputRecord::for_update(Some(stored), true, &units(to.0, to.1), now, None)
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
        assert_eq!(
            first
                .description(NOON + 1.0, None)
                .number_of_decreases_today,
            1
        );
        assert_eq!(first.last_increase_date_time, None);
        let second = update(first, (3, 6), NOON + 10.0);
        let mixed = update(second, (9, 2), NOON + 20.0);
        assert_eq!(mixed.decreases_today, 3);
        assert_eq!(mixed.last_increase_date_time, Some(NOON + 20.0));
        let raised = update(mixed, (10, 3), NOON + 30.0);
        assert_eq!(raised.last_decrease_date_time, Some(NOON + 20.0));
        let now = NOON + 31.0;
        assert_eq!(raised.description(now, None).number_of_decreases_today, 3);
        assert_eq!(
            raised
                .description(now + 86_400.0, None)
                .number_of_decreases_today,
            0
        );
        assert_eq!(
            raised
                .description(now + 86_400.0, None)
                .last_decrease_date_time,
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
        let next = TableThroughputRecord::for_update(
            Some(prior),
            true,
            &units(3, 6),
            NOON + 10.0,
            Some(NOON + 70.0),
        );
        assert_eq!(
            next.description(NOON + 10.0, None)
                .number_of_decreases_today,
            1
        );
        assert_eq!(
            next.description(NOON + 71.0, None)
                .number_of_decreases_today,
            2
        );
        assert!(
            next.description(NOON + 10.0, None)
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
            TableThroughputRecord::for_update(Some(stored), false, &units(4, 6), NOON, None);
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
        assert_eq!(record.description(start, None).number_of_decreases_today, 2);
        assert_eq!(
            record
                .description(start + 86_399.0, None)
                .number_of_decreases_today,
            2
        );
        assert_eq!(
            record
                .description(start + 86_400.0, None)
                .number_of_decreases_today,
            0
        );
        assert_eq!(
            record
                .description(start - 1.0, None)
                .number_of_decreases_today,
            0
        );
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
            lowered.description(now + 5.0, None).last_increase_date_time,
            record.description(now + 5.0, None).last_increase_date_time
        );
    }

    /// A request that carries no `ProvisionedThroughput` and opens a window
    /// after the raise's window ended stores the folded record, so its
    /// `UPDATING` answers keep the settled instant. Inside the raise's window
    /// it stores the record unchanged.
    #[test]
    fn folding_a_record_follows_the_end_of_its_window() {
        let now = epoch_seconds_now();
        let raised = raise(None, (9, 11), now - 10.0, now - 8.0);
        let folded = raised.folded(now);
        assert_eq!(folded.settled_at, None);
        assert_eq!(
            folded
                .description(now, Some(now + 2.0))
                .last_increase_date_time,
            Some(((now - 8.0) * 1000.0).round() / 1000.0)
        );
        let open = raise(None, (9, 11), now - 1.0, now + 1.0);
        assert_eq!(open.folded(now), open);
    }
}
