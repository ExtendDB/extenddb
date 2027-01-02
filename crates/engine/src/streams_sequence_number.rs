// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `SequenceNumber` of `GetShardIterator` for `AT_SEQUENCE_NUMBER` and
//! `AFTER_SEQUENCE_NUMBER`: which values are numbers. It also maps the
//! numbers a client sees and sends to the numbers the backends store.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::Shard;
use extenddb_storage::DEFAULT_SEQ_NUMBER_WIDTH;

use crate::decimal_digits::fold_decimal_digits;

/// The start reported for a shard stored with a start of zero, 10^20 + 10^16.
/// The service starts the shards of a new table's stream at 21 digits, from
/// 10^20 up. It reads from a shard's first record for its start minus 1, and
/// for its start minus 10^15 when that number is at least 10^20. It refuses
/// a 21-digit number below 10^20 (measured 2026-12-16, us-east-1). From this
/// start, both numbers are at least 10^20 and have 21 digits, the shortest
/// `SequenceNumber` that `GetShardIterator` accepts.
const START: u128 = 10u128.pow(20) + 10u128.pow(16);

/// The engine reports a stored counter number `n` as `OFFSET + n`, in 22
/// digits, as the service reports the records of a new table's stream. The
/// service reads from a shard's first record for `500000000000000000000` and
/// `1000000000000000000000` (measured 2026-12-16, us-east-1). Every number
/// from [`START`] to `OFFSET` is below every record of the shard.
const OFFSET: u128 = 10u128.pow(21);

/// Above every number an earlier release reported on `PostgreSQL`, `SQLite`
/// and `MongoDB`, whose counters are `i64`.
const OLD_LIMIT: u128 = 10u128.pow(19);

/// The number a client sees for the stored number `stored`, on a backend
/// whose numbers have `width` digits. Zero (the start of a shard, or the
/// ending of a shard with no record) is [`START`] on every backend. A counter
/// number `n` is `OFFSET + n`, and a Cassandra clock value stays as stored.
pub(crate) fn reported_number(stored: &str, width: usize) -> String {
    match stored.parse::<u128>() {
        Ok(0) => START.to_string(),
        Ok(n) if width == DEFAULT_SEQ_NUMBER_WIDTH => (OFFSET + n).to_string(),
        _ => stored.to_owned(),
    }
}

/// The shards of a `DescribeStream` answer with their numbers as a client
/// sees them ([`reported_number`]).
pub(crate) fn report_shards(shards: &mut [Shard], width: usize) {
    for range in shards.iter_mut().map(|s| &mut s.sequence_number_range) {
        range.starting_sequence_number = reported_number(&range.starting_sequence_number, width);
        if let Some(end) = &mut range.ending_sequence_number {
            *end = reported_number(end, width);
        }
    }
}

/// The stored number that the `SequenceNumber` `raw` of `AT_SEQUENCE_NUMBER`
/// or `AFTER_SEQUENCE_NUMBER` stands for, or `None` before the shard's first
/// record. On `PostgreSQL`, `SQLite` and `MongoDB` a number from `OFFSET` up
/// is `OFFSET + n` for the stored `n`. A number from `OLD_LIMIT` to `OFFSET`
/// is before the first record. A lower number is one that an earlier release
/// reported, and it stays as sent. Cassandra keeps every number as sent.
pub(crate) fn stored_number(raw: &str, width: usize) -> Result<Option<u128>, DynamoDbError> {
    let n = parse_sequence_number(raw)?;
    Ok(match n {
        _ if width != DEFAULT_SEQ_NUMBER_WIDTH => Some(n),
        n if n >= OFFSET => Some(n - OFFSET),
        n if n >= OLD_LIMIT => None,
        n => Some(n),
    })
}

/// A sequence number as a number, or "Invalid SequenceNumber for the shard".
///
/// The service refuses, with that sentence and after the shard check, every
/// value that is not decimal digits with an optional leading `+` (a letter,
/// a space, a sign other than `+`, a decimal point, a `0x` prefix, a
/// superscript, a circled digit, a digit outside the Basic Multilingual
/// Plane) and every number far from the numbers of the shard. It accepts
/// leading zeros, one leading `+`, and a decimal digit (category `Nd`) of any script below
/// U+10000, read as the digit it stands for (measured 2026-12-14 and
/// 2026-12-15, us-east-1, `AT` and `AFTER`, each request sent twice; 14
/// scripts, mixed scripts, and `+` before non-ASCII digits). A full-width
/// `+` is refused. [`fold_decimal_digits`] reads the digits as the `N`
/// check does; `u128` parsing then has the form of the rest.
///
/// shortcut: the service also refuses a number far from the numbers of the
/// shard itself, in its own number space. Each shard has its own range. On
/// two streams made in May 2025, a shard accepted its own start minus 10^9
/// and refused its own start minus 10^20, and the open shard refused the
/// start of the oldest shard. It also accepts numbers that no record holds.
/// A client can hold a number that an earlier release reported, below 10^19
/// on `MongoDB`, `PostgreSQL` and `SQLite`. Cassandra issues numbers of 23
/// digits. A range here would refuse numbers that clients hold.
/// Revisit with #622, together with the numbers below 10^19.
pub(crate) fn parse_sequence_number(raw: &str) -> Result<u128, DynamoDbError> {
    fold_decimal_digits(raw).parse::<u128>().map_err(|_| {
        DynamoDbError::ValidationException("Invalid SequenceNumber for the shard".to_owned())
    })
}

/// The AFTER position for `AFTER_SEQUENCE_NUMBER` `raw`: its stored number
/// ([`stored_number`]) as [`position_text`] writes it, or empty before the
/// shard's first record.
pub(crate) fn after_sequence_position(raw: &str, width: usize) -> Result<String, DynamoDbError> {
    Ok(stored_number(raw, width)?.map_or_else(String::new, |n| position_text(n, width)))
}

/// The stored number `n` as the text of an iterator position: zero-padded to
/// the backend's stored width, whose numbers compare as text. Text order is
/// numeric order only up to the width. Unchanged, a wider number would sort
/// by its leading digits: on Cassandra, whose 23-digit numbers start with
/// the clock's leading digits (`17` in 2026), 10^25 would sort below every
/// record. A wider number is above every stored number, and the largest
/// number of `width` digits keeps it there.
pub(crate) fn position_text(n: u128, width: usize) -> String {
    let largest = u32::try_from(width)
        .ok()
        .and_then(|w| 10u128.checked_pow(w))
        .map_or(u128::MAX, |p| p - 1);
    format!("{:0>width$}", n.min(largest))
}

#[cfg(test)]
mod tests {
    use extenddb_core::error::DynamoDbError;

    use super::{after_sequence_position, parse_sequence_number, reported_number};

    /// The forms the service accepts for `AT` and `AFTER` (measured
    /// 2026-12-14 and 2026-12-15, us-east-1, each sent twice): leading zeros,
    /// one leading `+`, and a decimal digit of a script below U+10000.
    #[test]
    fn accepted_forms_read_as_the_number() {
        let cases: &[(&str, u128)] = &[
            ("000000000000000000005", 5),
            ("+000000000000000000005", 5),
            ("0000000000000000000000005", 5),
            ("00000000000000000000\u{665}", 5),
            ("+0000000000000000000\u{665}0", 50),
            ("\u{ff11}00000000000000000000", 10u128.pow(20)),
            ("1\u{967}\u{e50}000000000000000000", 110 * 10u128.pow(18)),
        ];
        for (raw, n) in cases {
            assert_eq!(parse_sequence_number(raw).unwrap(), *n, "{raw:?}");
        }
    }

    /// The forms the service refuses for `AT` and `AFTER`, and 2^128.
    #[test]
    fn refused_forms_answer_invalid_for_the_shard() {
        let astral = "\u{1d7ce}".repeat(20) + "\u{1d7cf}";
        let bad = [
            "aaaaaaaaaaaaaaaaaaaaa",
            " 000000000000000000005",
            "000000000000000000005 ",
            "-00000000000000000005",
            "00000000000000000005.0",
            "0x00000000000000000005",
            "++00000000000000000005",
            "\u{ff0b}00000000000000000005",
            "\u{ff0d}00000000000000000005",
            "0000000000000000000\u{b2}5",
            "0000000000000000000\u{2460}5",
            "0000000000000000000\u{2166}5",
            astral.as_str(),
            "340282366920938463463374607431768211456",
            "9999999999999999999999999999999999999999",
        ];
        for raw in bad {
            for r in [
                parse_sequence_number(raw).map(|_| ()),
                after_sequence_position(raw, 21).map(|_| ()),
            ] {
                match r {
                    Err(DynamoDbError::ValidationException(m)) => {
                        assert_eq!(m, "Invalid SequenceNumber for the shard", "{raw:?}");
                    }
                    other => panic!("{raw:?}: expected refusal, got {other:?}"),
                }
            }
        }
    }

    /// The AFTER position is the number padded to the width of the backend:
    /// 21 digits on PostgreSQL, SQLite and MongoDB, 23 on Cassandra. A number
    /// wider than the width is the largest number of the width, so it sorts
    /// above every stored number as text.
    #[test]
    fn after_position_pads_to_the_backend_width() {
        let max = "340282366920938463463374607431768211455";
        let nines = "99999999999999999999999";
        let cases: &[(&str, usize, &str)] = &[
            ("000000000000000000005", 21, "000000000000000000005"),
            ("+000000000000000000005", 21, "000000000000000000005"),
            ("0000000000000000000000005", 21, "000000000000000000005"),
            ("000000000000000000005", 23, "00000000000000000000005"),
            ("+0000000000000000000000005", 23, "00000000000000000000005"),
            ("17984958819790000001650", 23, "17984958819790000001650"),
            ("99999999999999999999999", 23, nines),
            ("100000000000000000000000", 23, nines),
            ("100000000000000000000001", 23, nines),
            ("10000000000000000000000000", 23, nines),
            ("0010000000000000000000000000", 23, nines),
            (max, 23, nines),
            (max, 21, &nines[2..]),
        ];
        for (raw, width, expected) in cases {
            assert_eq!(
                &after_sequence_position(raw, *width).unwrap(),
                expected,
                "{raw} width={width}"
            );
        }
    }

    /// A width whose largest number does not fit a u128 leaves every u128
    /// as it is, padded to the width.
    #[test]
    fn position_of_a_width_past_u128_keeps_the_number() {
        let max = u128::MAX.to_string();
        assert_eq!(super::position_text(u128::MAX, 39), max);
        assert_eq!(super::position_text(u128::MAX, 40), format!("0{max}"));
        assert_eq!(super::position_text(5, 40), format!("{:0>40}", 5));
    }

    /// The AT position of a number wider than the width is the largest
    /// number of the width, as for AFTER.
    #[test]
    fn at_position_of_a_wider_number_is_the_largest_of_the_width() {
        let cases: &[(&str, usize, &str)] = &[
            ("100000000000000000000000", 23, "99999999999999999999999"),
            ("100000000000000000000001", 23, "99999999999999999999999"),
            ("10000000000000000000000001", 23, "99999999999999999999999"),
            ("1000000000000000000001", 21, "999999999999999999999"),
        ];
        for (raw, width, expected) in cases {
            let at = crate::streams_iterator_params::at_sequence_to_after(raw, *width, None);
            assert_eq!(&at.unwrap(), expected, "{raw} width={width}");
        }
    }

    /// `o` (out): the number a client sees for a stored one. `i` (in): the
    /// AFTER position of a number a client sends, empty before the shard's
    /// first record. 21 digits is `PostgreSQL`, `SQLite` and `MongoDB`, 23 is
    /// Cassandra. 10^22 is 9 * 10^21 stored, wider than 21 digits, so it maps
    /// to the largest 21-digit number.
    #[test]
    fn numbers_map_between_the_stored_and_the_reported_form() {
        type Map = fn(&str, usize) -> String;
        let o: Map = reported_number;
        let i: Map = |n, w| after_sequence_position(n, w).unwrap();
        let rows: &[(Map, &str, usize, &str)] = &[
            (o, "000000000000000000000", 21, "100010000000000000000"),
            (o, "00000000000000000000000", 23, "100010000000000000000"),
            (o, "000001797432632000001", 21, "1000001797432632000001"),
            (o, "17974365036100000006274", 23, "17974365036100000006274"),
            (i, "9999999999999999999", 21, "009999999999999999999"),
            (i, "10000000000000000000", 21, ""),
            (i, "100009999999999999999", 21, ""),
            (i, "100010000000000000000", 21, ""),
            (i, "100010000000000000001", 21, ""),
            (i, "500000000000000000000", 21, ""),
            (i, "999999999999999999999", 21, ""),
            (i, "1000000000000000000000", 21, "000000000000000000000"),
            (i, "1000000000000000000001", 21, "000000000000000000001"),
            (i, "10000000000000000000000", 21, "999999999999999999999"),
            (i, "100010000000000000000", 23, "00100010000000000000000"),
            (i, "17974365036100000006274", 23, "17974365036100000006274"),
        ];
        let wrong: Vec<_> = rows
            .iter()
            .filter(|(map, number, width, expected)| map(number, *width) != *expected)
            .map(|(map, number, width, _)| (*number, *width, map(number, *width)))
            .collect();
        assert!(wrong.is_empty(), "rows that map wrong: {wrong:?}");
    }
}
