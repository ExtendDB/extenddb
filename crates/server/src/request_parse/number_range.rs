// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Capacity figures past the range of a 64-bit float in a request body.

use crate::request_syntax::number_byte;

/// The members whose figure [`saturate_capacity_figures`] reads. Each is read
/// by `extenddb_core::serde_helpers::deserialize_capacity_units`, which
/// saturates a float at the 64-bit bounds.
const CAPACITY_MEMBERS: [&str; 2] = ["ReadCapacityUnits", "WriteCapacityUnits"];

/// The largest written exponent the service reads. A larger one, either
/// sign, is `Bad number format` (measured 2026-12-25 and 2026-12-28,
/// us-east-1: `1e2147483648`, `1e0002147483648`, `0.01e2147483648` and
/// `1e-2147483648`).
const MAX_EXPONENT: i64 = 2_147_483_647;

/// The text the service reads a `ReadCapacityUnits` or `WriteCapacityUnits`
/// token as, for a token `serde_json` refuses as out of range, or `None` to
/// leave the token as sent. Measured 2026-12-25 and 2026-12-28, us-east-1,
/// each request twice: the service keys on the exponent of the value's first
/// significant digit. Below [`MAX_EXPONENT`] it reads the largest figure of
/// the token's sign (`1e400`, `1e2147483646`, `0.1e2147483647`,
/// `1.7976931348623158e308`, a 1 followed by 400 zeros), and from it on it
/// reads 0 (`1e2147483647`, `10e2147483646`, `-1.5e2147483647`). The largest
/// float stands for the largest figure, since the capacity reader saturates
/// it. A token past [`MAX_EXPONENT`] as written is left for the parse to
/// refuse, as the service refuses it.
fn capacity_text(token: &[u8]) -> Option<&'static str> {
    let negative = token.first() == Some(&b'-');
    let t = token.strip_prefix(b"-").unwrap_or(token);
    let int_len = t.iter().take_while(|b| b.is_ascii_digit()).count();
    if int_len == 0 || (int_len > 1 && t[0] == b'0') {
        return None;
    }
    let (int, mut rest) = t.split_at(int_len);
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
    if exponent.abs() > MAX_EXPONENT || serde_json::from_slice::<serde_json::Number>(token).is_ok()
    {
        return None;
    }
    // The exponent of the first significant digit. serde_json refuses no zero.
    let leading = if int == b"0" {
        let k = frac.iter().position(|&b| b != b'0')?;
        exponent - 1 - i64::try_from(k).ok()?
    } else {
        exponent + i64::try_from(int_len - 1).ok()?
    };
    Some(match (leading >= MAX_EXPONENT, negative) {
        (true, _) => "0",
        (false, false) => "1.7976931348623157e308",
        (false, true) => "-1.7976931348623157e308",
    })
}

/// Whether the JSON string literal `key` (with its quotes) names one of the
/// [`CAPACITY_MEMBERS`]. A key with an escape is decoded as the parse reads it.
fn is_capacity_key(key: &[u8]) -> bool {
    let inner = &key[1..key.len() - 1];
    if inner.contains(&b'\\') {
        serde_json::from_slice::<String>(key).is_ok_and(|k| CAPACITY_MEMBERS.contains(&k.as_str()))
    } else {
        CAPACITY_MEMBERS.iter().any(|m| m.as_bytes() == inner)
    }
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
pub(super) fn saturate_capacity_figures(body: &[u8]) -> Option<Vec<u8>> {
    let mut out: Option<Vec<u8>> = None;
    // The index of the first byte not yet copied to `out`.
    let mut copied = 0;
    // The last string literal, while only whitespace follows it, and whether
    // a `:` came after it.
    let mut key: Option<(usize, usize, bool)> = None;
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
            i += 1;
            continue;
        }
        let after_key = key.take();
        if !number_byte(b) {
            i += 1;
            continue;
        }
        let end = body[i..]
            .iter()
            .position(|&b| !number_byte(b))
            .map_or(body.len(), |n| i + n);
        let text = after_key
            .filter(|&(s, e, colon)| colon && is_capacity_key(&body[s..e]))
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
            "01e400",
            "-",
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
        ] {
            let body = format!(r#"{{"WriteCapacityUnits":{number}}}"#);
            assert_eq!(saturated(&body), None, "{number}");
        }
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
}
