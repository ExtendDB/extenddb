// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The capacity figures of a `CreateTable` or `UpdateTable` body, read from
//! their text as the service reads them.
//!
//! `serde_json` holds a decimal figure, and an integer past the 64-bit
//! range, as an `f64`, which drops digits past about 16. The service reads
//! the figure's text: an integer past the range is held at the nearest end,
//! and a figure with a fraction or an exponent keeps the low 64 bits of its
//! whole part when that part has at most 19 digits, and is held at the
//! nearest end when it has more (measured in us-east-1 on 2026-12-30 and
//! 2026-12-31, each figure twice: `-9223372036854775809.0` and
//! `-9.223372036854776e+18` are not named, `-9223372036854775808.5` and
//! `-9300000000000000000` are named as `-9223372036854775808`, and
//! `-9007199254740993.5` as `-9007199254740993`).

use std::collections::HashMap;

use serde_json::Value;
use serde_json::value::RawValue;

const FIGURES: [&str; 2] = ["ReadCapacityUnits", "WriteCapacityUnits"];

/// Write each capacity figure of a `CreateTable` or `UpdateTable` `value`
/// that `serde_json` read as an `f64` as the integer the service reads from
/// its text in `body`. Other operations, and a figure read as an integer,
/// are left as they are.
///
/// shortcut: a member below the body is read with `serde_json`'s default
/// depth limit, so a figure beside a member nested 128 levels deep keeps its
/// `f64`; revisit if such a body needs the exact reading.
pub(crate) fn mark_capacity_figures(operation: &str, body: &[u8], value: &mut Value) {
    let paths: &[&[&str]] = match operation {
        "CreateTable" => &[
            &["ProvisionedThroughput"],
            &["GlobalSecondaryIndexes", "*", "ProvisionedThroughput"],
        ],
        "UpdateTable" => &[
            &["ProvisionedThroughput"],
            &[
                "GlobalSecondaryIndexUpdates",
                "*",
                "Create",
                "ProvisionedThroughput",
            ],
            &[
                "GlobalSecondaryIndexUpdates",
                "*",
                "Update",
                "ProvisionedThroughput",
            ],
        ],
        _ => return,
    };
    if !paths.iter().any(|path| has_float(value, path)) {
        return;
    }
    // A body that does not parse as sent is read with its numbers rewritten,
    // as `value` was.
    let texts = crate::request_parse::member_texts(body).or_else(|| {
        crate::request_parse::member_texts(&crate::request_parse::rewrite_numbers(body, false)?)
    });
    let Some(texts) = texts else { return };
    for path in paths {
        let (first, rest) = path.split_first().expect("a path has a member");
        if let (Some(member), Some(text)) = (value.get_mut(*first), texts.get(*first)) {
            mark(member, text.get(), rest);
        }
    }
}

/// Whether a figure at the end of `path` below `value` is an `f64`.
fn has_float(value: &Value, path: &[&str]) -> bool {
    match path.split_first() {
        None => FIGURES
            .iter()
            .any(|name| value.get(*name).is_some_and(Value::is_f64)),
        Some((&"*", rest)) => value
            .as_array()
            .is_some_and(|items| items.iter().any(|item| has_float(item, rest))),
        Some((member, rest)) => value.get(*member).is_some_and(|v| has_float(v, rest)),
    }
}

/// The walk of [`mark_capacity_figures`] below `value`, whose text is `text`.
fn mark(value: &mut Value, text: &str, path: &[&str]) {
    match path.split_first() {
        None => {
            let Ok(texts) = serde_json::from_str::<HashMap<String, Box<RawValue>>>(text) else {
                return;
            };
            for name in FIGURES {
                if let (Some(figure), Some(text)) = (value.get_mut(name), texts.get(name))
                    && figure.is_f64()
                    && let Some(whole) = service_reading(text.get())
                {
                    *figure = Value::from(whole);
                }
            }
        }
        Some((&"*", rest)) => {
            let (Some(items), Ok(texts)) = (
                value.as_array_mut(),
                serde_json::from_str::<Vec<Box<RawValue>>>(text),
            ) else {
                return;
            };
            for (item, text) in items.iter_mut().zip(&texts) {
                mark(item, text.get(), rest);
            }
        }
        Some((member, rest)) => {
            let Ok(texts) = serde_json::from_str::<HashMap<String, Box<RawValue>>>(text) else {
                return;
            };
            if let (Some(child), Some(text)) = (value.get_mut(*member), texts.get(*member)) {
                mark(child, text.get(), rest);
            }
        }
    }
}

/// The 64-bit figure the service reads from the JSON number `text`, or
/// `None` when `text` is not a number.
fn service_reading(text: &str) -> Option<i64> {
    let (negative, unsigned) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], Some(&unsigned[at + 1..])),
        None => (unsigned, None),
    };
    let (int_digits, frac_digits) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = || int_digits.bytes().chain(frac_digits.bytes());
    if int_digits.is_empty() || !digits().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let exponent = match exponent {
        None => 0,
        Some(e) => {
            let (sign, e) = match e.strip_prefix('-') {
                Some(e) => (-1, e),
                None => (1, e.strip_prefix('+').unwrap_or(e)),
            };
            if e.is_empty() || !e.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            sign * e.bytes().fold(0_i64, |n, b| {
                n.saturating_mul(10).saturating_add(i64::from(b - b'0'))
            })
        }
    };
    let integer = !unsigned.contains(['.', 'e', 'E']);
    let all: Vec<u8> = digits().collect();
    // The whole part is the digits before the point, which the exponent
    // moves, with zeros after them when it moves past the last digit.
    let point = i64::try_from(int_digits.len())
        .ok()?
        .saturating_add(exponent);
    let kept = usize::try_from(point.clamp(0, i64::try_from(all.len()).ok()?)).ok()?;
    let lead = all[..kept].iter().take_while(|b| **b == b'0').count();
    let zeros = usize::try_from(point)
        .unwrap_or(0)
        .saturating_sub(all.len());
    let length = (kept - lead).saturating_add(zeros);
    let end = if negative { i64::MIN } else { i64::MAX };
    if length > 19 {
        return Some(end);
    }
    let mut whole = all[lead..kept]
        .iter()
        .chain(std::iter::repeat_n(&b'0', zeros))
        .fold(0_i128, |n, b| n * 10 + i128::from(b - b'0'));
    if negative {
        whole = -whole;
    }
    if integer {
        Some(i64::try_from(whole).unwrap_or(end))
    } else {
        // `as` keeps the low 64 bits.
        #[allow(clippy::cast_possible_truncation)]
        Some(whole as i64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_figure_reads_as_the_service_reads_its_text() {
        // Each as measured on the service on 2026-12-30 or 2026-12-31.
        for (text, whole) in [
            ("-9223372036854775809.0", 9_223_372_036_854_775_807),
            ("-9223372036854775810.0", 9_223_372_036_854_775_806),
            ("-9999999999999999999.9", 8_446_744_073_709_551_617),
            ("-9.223372036854776e+18", 9_223_372_036_854_775_616),
            ("-9223372036854775808.5", i64::MIN),
            ("-9300000000000000000", i64::MIN),
            ("-99999999999999999999", i64::MIN),
            ("-9223372036854775807.5", -9_223_372_036_854_775_807),
            ("-9007199254740993.5", -9_007_199_254_740_993),
            ("-0.000000000000000001e19", -10),
            ("-1234567890123456789e-1", -123_456_789_012_345_678),
            ("-92233720368547758090e-1", 9_223_372_036_854_775_807),
            ("1.9999999999999999", 1),
            ("-1e19", i64::MIN),
            ("1e30", i64::MAX),
            ("-9.3e18", 9_146_744_073_709_551_616),
            ("9.3e18", -9_146_744_073_709_551_616),
            ("-0.5", 0),
            ("1e-400", 0),
            ("-0", 0),
            ("-1e0", -1),
        ] {
            assert_eq!(service_reading(text), Some(whole), "{text}");
        }
    }

    #[test]
    fn only_float_figures_of_the_two_operations_are_written() {
        let body = br#"{"TableName":"t","ProvisionedThroughput":{"ReadCapacityUnits":-9223372036854775809.0,"WriteCapacityUnits":5},"GlobalSecondaryIndexUpdates":[null,{"Update":{"IndexName":"g","ProvisionedThroughput":{"ReadCapacityUnits":-9300000000000000000,"WriteCapacityUnits":1.5}}}]}"#;
        let parsed: Value = serde_json::from_slice(body).unwrap();
        let mut value = parsed.clone();
        mark_capacity_figures("UpdateTable", body, &mut value);
        let pt = &value["ProvisionedThroughput"];
        assert_eq!(pt["ReadCapacityUnits"], Value::from(i64::MAX));
        assert_eq!(pt["WriteCapacityUnits"], Value::from(5));
        let update = &value["GlobalSecondaryIndexUpdates"][1]["Update"]["ProvisionedThroughput"];
        assert_eq!(update["ReadCapacityUnits"], Value::from(i64::MIN));
        assert_eq!(update["WriteCapacityUnits"], Value::from(1));
        let mut other = parsed.clone();
        mark_capacity_figures("DescribeTable", body, &mut other);
        assert_eq!(other, parsed);
    }
}
