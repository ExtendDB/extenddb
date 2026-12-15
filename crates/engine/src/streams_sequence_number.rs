// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `SequenceNumber` of `GetShardIterator` for `AT_SEQUENCE_NUMBER` and
//! `AFTER_SEQUENCE_NUMBER`: which values are numbers.

use extenddb_core::error::DynamoDbError;

use crate::decimal_digits::fold_decimal_digits;

/// A sequence number as a number, or "Invalid SequenceNumber for the shard".
///
/// The service refuses, with that sentence and after the shard check, every
/// value that is not decimal digits with an optional leading `+` (a letter,
/// a space, a sign other than `+`, a decimal point, a `0x` prefix, a
/// superscript, a circled digit, a digit outside the Basic Multilingual
/// Plane) and every number outside the range of the stream. It accepts leading zeros, one
/// leading `+`, and a decimal digit (category `Nd`) of any script below
/// U+10000, read as the digit it stands for (measured 2026-12-14 and
/// 2026-12-15, us-east-1, `AT` and `AFTER`, each request sent twice; 14
/// scripts, mixed scripts, and `+` before non-ASCII digits). A full-width
/// `+` is refused. [`fold_decimal_digits`] reads the digits as the `N`
/// check does; `u128` parsing then has the form of the rest.
///
/// shortcut: the service also refuses a number below the start of the
/// stream's first shard and one above a ceiling, both in its own number
/// space and both moving with the stream. On a stream made in May 2025,
/// whose open shard starts at 2640616800004092081173347361, it refused 10^19
/// to 10^22 and accepted the start minus 1 and plus 1. It also accepts
/// numbers that no record holds. ExtendDB issues counters of 21 digits on
/// MongoDB, PostgreSQL and SQLite, below that floor, and numbers of 23
/// digits on Cassandra. `DescribeStream` reports 0 as a shard's start, so a
/// floor here would refuse every number those three backends issue. Revisit
/// if sequence numbers move to the service's number space.
pub(crate) fn parse_sequence_number(raw: &str) -> Result<u128, DynamoDbError> {
    fold_decimal_digits(raw).parse::<u128>().map_err(|_| {
        DynamoDbError::ValidationException("Invalid SequenceNumber for the shard".to_owned())
    })
}

/// The AFTER position for AFTER_SEQUENCE_NUMBER `raw`: the number, zero-padded
/// to the backend's stored width, as for `at_sequence_to_after`. Stored
/// numbers compare as text, which matches numeric order for a number up to
/// the width.
pub(crate) fn after_sequence_position(raw: &str, width: usize) -> Result<String, DynamoDbError> {
    Ok(format!("{:0>width$}", parse_sequence_number(raw)?))
}

#[cfg(test)]
mod tests {
    use extenddb_core::error::DynamoDbError;

    use super::{after_sequence_position, parse_sequence_number};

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
    /// wider than the width keeps its digits.
    #[test]
    fn after_position_pads_to_the_backend_width() {
        let max = "340282366920938463463374607431768211455";
        let cases: &[(&str, usize, &str)] = &[
            ("000000000000000000005", 21, "000000000000000000005"),
            ("+000000000000000000005", 21, "000000000000000000005"),
            ("0000000000000000000000005", 21, "000000000000000000005"),
            ("000000000000000000005", 23, "00000000000000000000005"),
            ("+0000000000000000000000005", 23, "00000000000000000000005"),
            ("1000000000000000000000", 21, "1000000000000000000000"),
            (max, 23, max),
        ];
        for (raw, width, expected) in cases {
            assert_eq!(
                &after_sequence_position(raw, *width).unwrap(),
                expected,
                "{raw} width={width}"
            );
        }
    }
}
