// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Capacity figures past the range of a 64-bit float in a request body.

use std::borrow::Cow;
use std::collections::HashSet;
use std::hash::{BuildHasher, RandomState};

use crate::request_syntax::number_byte;

/// The members whose figure [`saturate_capacity_figures`] reads. Each is read
/// by `extenddb_core::serde_helpers::deserialize_capacity_units`, which
/// saturates a float at the 64-bit bounds.
const CAPACITY_MEMBERS: [&str; 2] = ["ReadCapacityUnits", "WriteCapacityUnits"];

/// The largest written exponent the service reads in a token of 100
/// characters or fewer. A larger one, either sign, is `Bad number format`
/// (measured 2026-12-25 and 2026-12-28, us-east-1: `1e2147483648`,
/// `1e0002147483648`, `0.01e2147483648` and `1e-2147483648`).
const MAX_EXPONENT: i64 = 2_147_483_647;

/// The length past which the service reads a token by another rule.
const LONG_TOKEN: usize = 100;

/// The text the service reads a `ReadCapacityUnits` or `WriteCapacityUnits`
/// token as, for a token `serde_json` refuses as out of range, or `None` to
/// leave the token as sent. Measured 2026-12-25 to 2026-12-30, us-east-1,
/// each request twice: the service keys on the exponent of the value's first
/// significant digit. Below [`MAX_EXPONENT`] it reads the largest figure of
/// the token's sign (`1e400`, `1e2147483646`, `0.1e2147483647`,
/// `1.7976931348623158e308`, a 1 followed by 400 zeros), and from it on it
/// reads 0 (`1e2147483647`, `10e2147483646`, `-1.5e2147483647`). A token
/// longer than [`LONG_TOKEN`] characters as sent, sign and leading zeros
/// included, reads 0 one exponent later, from 2147483648 on (`1.`, 88 zeros
/// and `e2147483647` reads the largest figure). Such a token whose integer part
/// is 0 reads as 0 when its fraction starts with 23 or more zeros, and as the
/// largest figure of its sign otherwise. The largest float stands for the
/// largest figure, since the capacity reader saturates it. A token past
/// [`MAX_EXPONENT`] as written is left for the parse to refuse, as the service
/// refuses it at 100 characters or fewer; a longer one it reads (#2927).
fn capacity_text(token: &[u8]) -> Option<&'static str> {
    let negative = token.first() == Some(&b'-');
    let t = token.strip_prefix(b"-").unwrap_or(token);
    let digits = t.iter().take_while(|b| b.is_ascii_digit()).count();
    if digits == 0 {
        return None;
    }
    // The service reads leading zeros as the digits they lead.
    let lead = t[..digits - 1].iter().take_while(|&&b| b == b'0').count();
    let (int, mut rest) = t[lead..].split_at(digits - lead);
    let mut frac: &[u8] = &[];
    if let Some(r) = rest.strip_prefix(b".") {
        let n = r.iter().take_while(|b| b.is_ascii_digit()).count();
        if n == 0 {
            return None;
        }
        (frac, rest) = r.split_at(n);
    }
    let exponent = match rest {
        [] => 0,
        [b'e' | b'E', digits @ ..] => std::str::from_utf8(digits).ok()?.parse::<i64>().ok()?,
        _ => return None,
    };
    let unpadded = [&token[..usize::from(negative)], &t[lead..]].concat();
    if exponent.unsigned_abs() > MAX_EXPONENT.unsigned_abs()
        || serde_json::from_slice::<serde_json::Number>(&unpadded).is_ok()
    {
        return None;
    }
    let long = token.len() > LONG_TOKEN;
    let zero = if int == b"0" {
        // serde_json refuses no zero, so a digit past the zeros is there.
        let zeros = frac.iter().position(|&b| b != b'0')?;
        long && zeros >= 23
    } else {
        // The exponent of the first significant digit.
        exponent + i64::try_from(int.len() - 1).ok()? >= MAX_EXPONENT + i64::from(long)
    };
    Some(match (zero, negative) {
        (true, _) => "0",
        (false, false) => "1.7976931348623157e308",
        (false, true) => "-1.7976931348623157e308",
    })
}

/// The name the JSON string literal `key` (with its quotes) holds. A key with
/// an escape is decoded as the parse reads it.
fn member_name(key: &[u8]) -> Cow<'_, [u8]> {
    let inner = &key[1..key.len() - 1];
    if inner.contains(&b'\\')
        && let Ok(name) = serde_json::from_slice::<String>(key)
    {
        return Cow::Owned(name.into_bytes());
    }
    Cow::Borrowed(inner)
}

/// The index just past the string literal that opens at `start`, or `None`
/// when it is not closed. An escaped quote does not close it.
fn string_end(body: &[u8], start: usize) -> Option<usize> {
    let mut i = start + 1;
    while i < body.len() {
        match body[i] {
            b'\\' => i += 2,
            b'"' => return Some(i + 1),
            _ => i += 1,
        }
    }
    None
}

/// `body` with each number token that is the value of a `ReadCapacityUnits`
/// or `WriteCapacityUnits` member, and that `serde_json` refuses as out of
/// range, written as [`capacity_text`] reads it, or `None` when `body` has
/// none. Every other member keeps its token as sent, so the parse refuses a
/// body with such a token anywhere else, as before (an engine reader would
/// otherwise take the rewritten figure as sent: #1986). Only bytes outside
/// strings change, and the pass never recurses. The copy holds at most about
/// 1.8 times the body: the shortest token rewritten, `1e309` after a 20 byte
/// key, grows by 17 bytes.
///
/// A body that repeats a member name in one object is `None` too, so the
/// parse refuses it as main does. The service refuses a repeated modeled
/// member name with `Duplicate key found in payload` (measured 2026-12-29,
/// us-east-1, beside `1e400` in the same object, in another object and at
/// the top level), where the parse would read the last value. It reads a
/// repeated name it does not model, which this pass cannot tell apart
/// (#1844). The pass keeps a 64-bit hash of each name of each open object.
/// With one object of the shortest distinct names, the whole check peaked at
/// 3.00 times the body (`request_parse_memory_tests`).
pub(super) fn saturate_capacity_figures(body: &[u8]) -> Option<Vec<u8>> {
    let mut out: Option<Vec<u8>> = None;
    // The index of the first byte not yet copied to `out`.
    let mut copied = 0;
    // The last string literal, while only whitespace follows it, and whether
    // a `:` came after it.
    let mut key: Option<(usize, usize, bool)> = None;
    // The names seen in each open object, or `None` for an open array.
    let mut open: Vec<Option<HashSet<u64>>> = Vec::new();
    let hasher = RandomState::new();
    let mut i = 0;
    while i < body.len() {
        let b = body[i];
        if b == b'"' {
            let end = string_end(body, i)?;
            key = Some((i, end, false));
            i = end;
            continue;
        }
        if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
            i += 1;
            continue;
        }
        if b == b':' {
            key = key.filter(|k| !k.2).map(|(s, e, _)| (s, e, true));
            if let (Some((s, e, _)), Some(Some(seen))) = (key, open.last_mut())
                && !seen.insert(hasher.hash_one(&*member_name(&body[s..e])))
            {
                return None;
            }
            i += 1;
            continue;
        }
        let after_key = key.take();
        match b {
            b'{' => open.push(Some(HashSet::new())),
            b'[' => open.push(None),
            b'}' | b']' => drop(open.pop()),
            _ => {}
        }
        if !number_byte(b) {
            i += 1;
            continue;
        }
        let end = body[i..]
            .iter()
            .position(|&b| !number_byte(b))
            .map_or(body.len(), |n| i + n);
        let text = after_key
            .filter(|&(s, e, colon)| {
                colon
                    && CAPACITY_MEMBERS
                        .iter()
                        .any(|m| m.as_bytes() == &*member_name(&body[s..e]))
            })
            .and_then(|_| capacity_text(&body[i..end]));
        if let Some(text) = text {
            let out = out.get_or_insert_with(Vec::new);
            out.extend_from_slice(&body[copied..i]);
            out.extend_from_slice(text.as_bytes());
            copied = end;
        }
        i = end;
    }
    let mut out = out?;
    out.extend_from_slice(&body[copied..]);
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saturated(body: &str) -> Option<String> {
        saturate_capacity_figures(body.as_bytes()).map(|b| String::from_utf8(b).unwrap())
    }

    const MAX: &str = "1.7976931348623157e308";
    const MIN: &str = "-1.7976931348623157e308";

    #[test]
    fn a_capacity_figure_past_the_float_range_is_read_by_its_exponent() {
        let z400 = format!("1{}", "0".repeat(400));
        let (negative, fraction) = (format!("-{z400}"), format!("{z400}.5"));
        let float_max = format!("17976931348623157{}", "0".repeat(292));
        let cases = [
            ("1e400", MAX),
            ("1E400", MAX),
            ("1.5e400", MAX),
            ("1e+309", MAX),
            ("-1e400", MIN),
            ("1e2147483646", MAX),
            ("1E2147483646", MAX),
            ("0.1e2147483647", MAX),
            ("0.001e2147483647", MAX),
            ("12345e2147483642", MAX),
            ("1.0e2147483646", MAX),
            ("-1e2147483646", MIN),
            ("1.7976931348623158e308", MAX),
            ("1.797693134862315807e308", MAX),
            ("17976931348623158e292", MAX),
            ("0.17976931348623158e309", MAX),
            ("-1.7976931348623158e308", MIN),
            (float_max.as_str(), MAX),
            (z400.as_str(), MAX),
            (negative.as_str(), MIN),
            (fraction.as_str(), MAX),
            ("1e2147483647", "0"),
            ("1E2147483647", "0"),
            ("1e+2147483647", "0"),
            ("1e02147483647", "0"),
            ("-1e2147483647", "0"),
            ("10e2147483646", "0"),
            ("10.0e2147483646", "0"),
            ("-10e2147483646", "0"),
            ("100e2147483645", "0"),
            ("12345e2147483643", "0"),
        ];
        let pad = |head: &str, len: usize, exp: &str| {
            format!("{head}{}{exp}", "0".repeat(len - head.len() - exp.len()))
        };
        let long = |sign: &str, zeros: usize, len: usize, exp: &str| {
            pad(&format!("{sign}0.{}1", "0".repeat(zeros)), len, exp)
        };
        let long_cases = [
            (long("", 86, 100, "e2147483647"), MAX),
            (long("", 87, 101, "e2147483647"), "0"),
            (long("", 23, 100, "e400"), MAX),
            (long("", 23, 101, "e400"), "0"),
            (long("", 22, 101, "e400"), MAX),
            (long("", 22, 200, "e400"), MAX),
            (long("", 23, 200, "e400"), "0"),
            (long("", 23, 111, "e+400"), "0"),
            (long("-", 23, 100, "e400"), MIN),
            (long("-", 23, 101, "e400"), "0"),
            (pad("1.", 101, "e2147483647"), MAX),
            (pad("1.", 100, "e2147483647"), "0"),
            (pad("-1.", 101, "e2147483647"), MIN),
            (pad("-1.", 100, "e2147483647"), "0"),
            (pad("10.", 101, "e2147483646"), MAX),
            (pad("10.", 100, "e2147483646"), "0"),
            (format!("1{}e2147483537", "0".repeat(110)), MAX),
            (format!("1{}e2147483538", "0".repeat(110)), "0"),
            // Leading zeros count toward the length.
            (long("0", 23, 101, "e400"), "0"),
            (long("0", 23, 100, "e400"), MAX),
            (long("-0", 23, 101, "e400"), "0"),
            (long("-0", 23, 100, "e400"), MIN),
            (pad("01.", 101, "e2147483647"), MAX),
            (pad("01.", 100, "e2147483647"), "0"),
            (pad("001.", 101, "e2147483647"), MAX),
            ("01e400".to_owned(), MAX),
            ("-01e400".to_owned(), MIN),
            ("00.5e400".to_owned(), MAX),
        ];
        let cases = cases
            .iter()
            .map(|&(n, t)| (n.to_owned(), t))
            .chain(long_cases);
        for (number, text) in cases {
            for member in CAPACITY_MEMBERS {
                let body = format!(r#"{{"A":"{number}","P":{{"{member}" : {number}}}}}"#);
                let want = format!(r#"{{"A":"{number}","P":{{"{member}" : {text}}}}}"#);
                assert_eq!(saturated(&body).as_deref(), Some(want.as_str()), "{number}");
            }
        }
    }

    #[test]
    fn a_figure_the_parse_reads_or_refuses_by_its_form_is_left_alone() {
        for number in [
            "1.7976931348623157e308",
            "1e308",
            "1e-400",
            "0e99999",
            "0.0e400",
            "9223372036854775808",
            "+1e400",
            "1e400.",
            "1e400e1",
            "-",
            // The service reads it as the largest figure (#1343).
            "1.e400",
            ".5e400",
            "1e",
            "1e+",
            "1e2147483648",
            "1E2147483648",
            "1e-2147483648",
            "0.1e2147483648",
            "1e0002147483648",
            "1e99999999999999999999",
            // `abs()` panics on these in a debug build; a release build wraps.
            "1e-9223372036854775808",
            "-1e-9223372036854775808",
            "1e9223372036854775807",
            // In range once the leading zeros go; the parse reads it.
            "007",
            "05",
        ] {
            let body = format!(r#"{{"WriteCapacityUnits":{number}}}"#);
            assert_eq!(saturated(&body), None, "{number}");
        }
        // The service reads a longer token past the exponent bound (#2927).
        let long = format!("1.{}e2147483648", "0".repeat(88));
        assert_eq!(
            saturated(&format!(r#"{{"WriteCapacityUnits":{long}}}"#)),
            None
        );
    }

    #[test]
    fn only_the_value_of_a_capacity_member_is_read() {
        for body in [
            r#"{"Limit":1e400}"#,
            r#"{"TimeRangeLowerBound":1e400}"#,
            r#"{"Statements":[{"Statement":1e400}]}"#,
            r#"{"PointInTimeRecoveryEnabled":1e400}"#,
            r#"{"WriteCapacityUnitsX":1e400}"#,
            r#"{"xWriteCapacityUnits":1e400}"#,
            r#"{"WriteCapacityUnits":[1e400]}"#,
            r#"["WriteCapacityUnits",1e400]"#,
            r#"{"A":"WriteCapacityUnits",1e400}"#,
            r#"{"WriteCapacityUnits"::1e400}"#,
            r#"{"A":"\"WriteCapacityUnits\":1e400"}"#,
            r#"{"A\":\"WriteCapacityUnits":1e400}"#,
            r#"{"WriteCapacityUnits":"1e400"}"#,
            r#"{"A\":1e400"#,
        ] {
            assert_eq!(saturated(body), None, "{body}");
        }
        assert_eq!(
            saturated(r#"{"Write\u0043apacityUnits":1e400,"Limit":1e400}"#).as_deref(),
            Some(r#"{"Write\u0043apacityUnits":1.7976931348623157e308,"Limit":1e400}"#)
        );
        assert_eq!(
            saturated("{\"A\\\\\":1,\"ReadCapacityUnits\"\n:\t1e400}").as_deref(),
            Some("{\"A\\\\\":1,\"ReadCapacityUnits\"\n:\t1.7976931348623157e308}")
        );
    }

    #[test]
    fn a_body_that_repeats_a_member_name_in_one_object_is_left_alone() {
        let pt = r#""ProvisionedThroughput":{"ReadCapacityUnits":1e400,"WriteCapacityUnits":5}"#;
        let p = r#""ProvisionedThroughput":{"ReadCapacityUnits""#;
        for body in [
            format!(r#"{{{p}:1e400,"ReadCapacityUnits":5}}}}"#),
            format!(r#"{{{p}:5,"ReadCapacityUnits":1e400}}}}"#),
            format!(r#"{{{p}:1e400,"Read\u0043apacityUnits":5}}}}"#),
            format!(r#"{{{p}:1e400,"WriteCapacityUnits":5,"WriteCapacityUnits":6}}}}"#),
            format!("{{{pt},{pt}}}"),
            format!(r#"{{"TableName":"t","TableName":"t",{pt}}}"#),
            format!(
                r#"{{{pt},"StreamSpecification":{{"StreamEnabled":true,"StreamEnabled":true}}}}"#
            ),
            format!(
                r#"{{{pt},"GlobalSecondaryIndexUpdates":[{{"Update":{{"IndexName":"g","IndexName":"g"}}}}]}}"#
            ),
            format!(
                r#"{{{pt},"StreamSpecification":{{"StreamEnabled":true}},"BillingMode":"PROVISIONED","BillingMode":"PROVISIONED"}}"#
            ),
        ] {
            assert_eq!(saturated(&body), None, "{body}");
        }
        // The same name in sibling or nested objects is no repeat.
        for body in [
            format!(r#"{{{pt},"G":[{{"Update":{{"IndexName":"g",{pt}}}}}]}}"#),
            format!(
                r#"{{"AttributeDefinitions":[{{"AttributeName":"pk"}},{{"AttributeName":"sk"}}],{pt}}}"#
            ),
            format!(
                r#"{{"AttributeDefinitions":[{{"AttributeName":"pk","AttributeType":"S"}}],{pt}}}"#
            ),
            format!(r#"{{"S":{{"S":{{"S":1}}}},{pt}}}"#),
        ] {
            let want = body.replace("1e400", MAX);
            assert_eq!(saturated(&body).as_deref(), Some(want.as_str()), "{body}");
        }
    }
}
