// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Query` and `Scan` int32 members read from the digits as written.

use serde_json::Value;

/// The `Query` and `Scan` members the service reads as an int32.
const INT32_MEMBERS: [&str; 3] = ["Limit", "Segment", "TotalSegments"];

/// Write each decimal int32 member of a `Query` or `Scan` `value` (parsed from
/// `body`) as the double of the integer the service reads from its digits. A
/// parsed `Number` holds the nearest double, so `-0.99999999999999999999`
/// reads as -1 there and as 0 in the service (measured 2026-12-31, us-east-1,
/// each body twice: a `Scan` `Segment` of it beside `TotalSegments` 2 is
/// accepted, and `Segment: -1.0` is named `-1`). The member stays a double, so
/// a check of its JSON type answers as before, though a refusal of #720 now
/// names the rewritten number.
pub(crate) fn truncate_int32_members(operation: &str, body: &[u8], value: &mut Value) {
    if !matches!(operation, "Query" | "Scan") {
        return;
    }
    let Some(members) = value.as_object_mut() else {
        return;
    };
    let decimal = |name: &&str| members.get(*name).is_some_and(Value::is_f64);
    if !INT32_MEMBERS.iter().any(decimal) {
        return;
    }
    let Some(texts) = crate::request_parse::member_texts_as_read(body) else {
        return;
    };
    for name in INT32_MEMBERS {
        if let (Some(member), Some(text)) = (members.get_mut(name), texts.get(name))
            && member.is_f64()
            && let Some(read) = truncated_int32(text.get())
        {
            *member = Value::from(f64::from(read));
        }
    }
}

/// The int32 the service reads from the JSON number `text`: the written
/// decimal truncated toward zero and saturated to the int32 range. `None` for
/// text that is not a number or an exponent past 64 bits.
fn truncated_int32(text: &str) -> Option<i32> {
    let (negative, rest) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text),
    };
    let (mantissa, exponent) = match rest.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (rest, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    if whole.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // The count of digits ahead of the point once the exponent moves it.
    let point = i64::try_from(whole.len()).ok()?.checked_add(exponent)?;
    let kept = usize::try_from(point.max(0)).ok()?;
    let integer = digits
        .get(..kept.min(digits.len()))?
        .trim_start_matches('0');
    let width = integer.len() + kept.saturating_sub(digits.len());
    let magnitude: i64 = if integer.is_empty() {
        0
    } else if width > 10 {
        i64::MAX
    } else {
        format!("{integer:0<width$}").parse().ok()?
    };
    let value = if negative { -magnitude } else { magnitude };
    i32::try_from(value.clamp(i32::MIN.into(), i32::MAX.into())).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_written_decimal_is_truncated_and_saturated() {
        for (text, read) in [
            ("-0.99999999999999999999", 0),
            ("0.99999999999999999999", 0),
            ("1.99999999999999999999", 1),
            ("-1.99999999999999999999", -1),
            ("999999.99999999999", 999_999),
            ("1000000.99999999999", 1_000_000),
            ("-9.99999999999999999e-1", 0),
            ("-1.0", -1),
            ("-1e0", -1),
            ("1E2", 100),
            ("1e-5", 0),
            ("-0", 0),
            ("0.5e1", 5),
            ("12.5e-1", 1),
            ("1e7", 10_000_000),
            ("1e10", i32::MAX),
            ("-1e30", i32::MIN),
            ("2147483647.9", i32::MAX),
            ("-2147483648.9", i32::MIN),
            ("9223372036854775808.5", i32::MAX),
            ("1e308", i32::MAX),
            ("1e-400", 0),
        ] {
            assert_eq!(truncated_int32(text), Some(read), "{text}");
        }
        assert_eq!(truncated_int32("1e99999999999999999999"), None);
    }

    #[test]
    fn only_a_decimal_query_or_scan_member_is_rewritten() {
        let body = br#"{"Limit": 0.99999999999999999999, "Segment": -0.99999999999999999999, "TotalSegments": 3, "X": 0.99999999999999999999}"#;
        let parsed: Value = serde_json::from_slice(body).unwrap();
        for operation in ["Query", "Scan"] {
            let mut value = parsed.clone();
            truncate_int32_members(operation, body, &mut value);
            assert!(value["Limit"].is_f64() && value["Limit"].as_f64() == Some(0.0));
            assert_eq!(value["Segment"].as_f64(), Some(0.0));
            assert!(value["TotalSegments"].is_u64());
            assert_eq!(value["X"], parsed["X"]);
        }
        let mut value = parsed.clone();
        truncate_int32_members("ExecuteStatement", body, &mut value);
        assert_eq!(value, parsed);
    }
}
