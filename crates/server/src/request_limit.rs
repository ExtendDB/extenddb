// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The top-level `Limit` of a `Query` or `ExecuteStatement` body, read as the
//! decimal number its text spells.
//!
//! The service reads a `Limit` that is not an integer token as the whole
//! number its text spells, truncated toward zero, whatever its digits,
//! exponent or leading zeros (measured 2026-12-18 and 2026-12-24, us-east-1:
//! `0.99999999999999999999`, `0.99999999999999999999e0`,
//! `9.9999999999999999999e-1` and `00.99999999999999999999` are read as 0,
//! `1.99999999999999999999` and `1.99999999999999999999E0` as 1, and
//! `-0.99999999999999999999e0` as 0). The parsed `Value` holds the nearest
//! double instead, which is 1.0 or 2.0 for those. On `Scan` and `ListTables`
//! a fractional `Limit` is refused (#2675) with a text that names the value
//! sent, so the read is left to these two operations.

use serde_json::Value;

use extenddb_core::error::DynamoDbError;

use crate::request_syntax::number_byte;

/// Replace the `Limit` of `value`, the parse of `body`, with the whole number
/// its text in `body` spells, still as a float, when `value` holds it as a
/// float. The text is read from `body` with a byte scan, so a body that only
/// parses with its numbers rewritten is read the same way.
///
/// # Errors
///
/// `SerializationException` `Bad number format` for a text whose exponent or
/// scale does not fit an int32, as the service answers (measured 2026-12-30:
/// `1e-2147483647` is read, `1e-2147483648`, `0.5e-2147483649` and
/// `0e99999999999999999999` are refused).
pub(crate) fn truncate_limit(body: &[u8], value: &mut Value) -> Result<(), DynamoDbError> {
    if !matches!(value.get("Limit"), Some(Value::Number(n)) if n.is_f64()) {
        return Ok(());
    }
    let Some(text) = top_level_number(body, b"Limit") else {
        return Ok(());
    };
    if !scale_fits(text) {
        return Err(DynamoDbError::SerializationException(
            "Bad number format".to_owned(),
        ));
    }
    if let Some(number) = whole_part(text).and_then(serde_json::Number::from_f64) {
        value["Limit"] = Value::Number(number);
    }
    Ok(())
}

/// Whether the exponent of the JSON number `text`, and its digits after the
/// point less that exponent, each fit an int32.
fn scale_fits(text: &[u8]) -> bool {
    let Some(at) = text.iter().position(|b| matches!(b, b'e' | b'E')) else {
        return true;
    };
    let fraction = text[..at]
        .iter()
        .position(|b| *b == b'.')
        .map_or(0, |point| at - point - 1);
    std::str::from_utf8(&text[at + 1..])
        .ok()
        .and_then(|exponent| exponent.parse::<i32>().ok())
        .is_some_and(|exponent| {
            i64::try_from(fraction)
                .is_ok_and(|fraction| i32::try_from(fraction - i64::from(exponent)).is_ok())
        })
}

/// The text of the number that the last top-level member `name` of the JSON
/// object `body` holds, or `None` when that member holds no number. The scan
/// never recurses. A name written with escapes is matched by what it spells
/// (measured 2026-12-30: `"Li\u006dit": 1.99999999999999999999` returns 1
/// item).
fn top_level_number<'a>(body: &'a [u8], name: &[u8]) -> Option<&'a [u8]> {
    let skip_space = |mut at: usize| {
        while body.get(at).is_some_and(u8::is_ascii_whitespace) {
            at += 1;
        }
        at
    };
    let mut found = None;
    let mut depth = 0usize;
    let mut expect_name = false;
    let mut i = 0;
    while i < body.len() {
        match body[i] {
            b'"' => {
                let start = i + 1;
                i = start;
                while i < body.len() && body[i] != b'"' {
                    i += if body[i] == b'\\' { 2 } else { 1 };
                }
                if depth == 1 && expect_name {
                    expect_name = false;
                    let colon = skip_space(i + 1);
                    if body.get(colon) == Some(&b':') && spells(body.get(start - 1..=i), name) {
                        let value = skip_space(colon + 1);
                        let len = body[value..]
                            .iter()
                            .take_while(|b| number_byte(**b))
                            .count();
                        found = (len > 0).then(|| &body[value..value + len]);
                    }
                }
            }
            b'{' | b'[' => {
                depth += 1;
                expect_name = depth == 1 && body[i] == b'{';
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            b',' => expect_name = depth == 1,
            _ => {}
        }
        i += 1;
    }
    found
}

/// Whether the JSON string `quoted`, quotes included, spells `name`.
fn spells(quoted: Option<&[u8]>, name: &[u8]) -> bool {
    let Some(quoted) = quoted else { return false };
    let raw = &quoted[1..quoted.len() - 1];
    if !raw.contains(&b'\\') {
        return raw == name;
    }
    unescaped_is(raw, name)
}

/// Whether the JSON string body `raw` (between the quotes, with a backslash in
/// it) spells the ASCII `name`. Only the escapes JSON allows are read; a
/// surrogate pair or a malformed escape spells no ASCII name.
fn unescaped_is(raw: &[u8], name: &[u8]) -> bool {
    let mut want = name.iter();
    let mut i = 0;
    while i < raw.len() {
        let byte = if raw[i] == b'\\' {
            i += 1;
            match raw.get(i) {
                Some(b'u') => {
                    let hex = raw
                        .get(i + 1..i + 5)
                        .and_then(|h| std::str::from_utf8(h).ok());
                    let Some(code) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) else {
                        return false;
                    };
                    i += 4;
                    code
                }
                Some(b'"') => b'"',
                Some(b'\\') => b'\\',
                Some(b'/') => b'/',
                Some(b'b') => 8,
                Some(b'f') => 12,
                Some(b'n') => b'\n',
                Some(b'r') => b'\r',
                Some(b't') => b'\t',
                _ => return false,
            }
        } else {
            raw[i]
        };
        if want.next() != Some(&byte) {
            return false;
        }
        i += 1;
    }
    want.next().is_none()
}

/// The number the JSON number `text` spells, truncated toward zero, as a
/// float (`-0.5` gives `-0.0`). `None` for a text that is not a number with
/// an exponent that fits an `i64`, or whose whole part has more than 400
/// digits, which no double holds.
fn whole_part(text: &[u8]) -> Option<f64> {
    let text = std::str::from_utf8(text).ok()?;
    let (sign, text) = text
        .strip_prefix('-')
        .map_or(("", text), |rest| ("-", rest));
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let digits = format!("{int}{frac}");
    let point = i64::try_from(int.len()).ok()?.checked_add(exponent)?;
    let whole = match usize::try_from(point) {
        Err(_) | Ok(0) => "0".to_owned(),
        Ok(point) if point <= digits.len() => digits[..point].to_owned(),
        Ok(point) if point - digits.len() <= 400 => {
            let zeros = "0".repeat(point - digits.len());
            digits + &zeros
        }
        Ok(_) => return None,
    };
    format!("{sign}{whole}").parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(body: &str) -> Option<f64> {
        let mut value: Value = serde_json::from_str(body).unwrap();
        truncate_limit(body.as_bytes(), &mut value).unwrap();
        value["Limit"].as_f64()
    }

    #[test]
    fn an_exponent_or_scale_past_int32_is_a_bad_number() {
        for (text, fits) in [
            ("1e-2147483647", true),
            ("1.5e+5", true),
            ("1e-2147483648", false),
            ("0.5e-2147483649", false),
            ("0e99999999999999999999", false),
        ] {
            let body = format!(r#"{{"Limit":{text}}}"#);
            let mut value: Value = serde_json::from_str(&body).unwrap();
            let read = truncate_limit(body.as_bytes(), &mut value);
            assert_eq!(read.is_ok(), fits, "{text}");
        }
    }

    #[test]
    fn a_limit_keeps_the_whole_part_its_text_spells() {
        let limit = |text: &str| read(&format!(r#"{{"TableName":"t","Limit":{text}}}"#));
        for (text, whole) in [
            ("0.99999999999999999999", 0.0),
            ("1.99999999999999999999", 1.0),
            ("1.99999999999999999999E0", 1.0),
            ("0.99999999999999999999e0", 0.0),
            ("9.9999999999999999999e-1", 0.0),
            ("1.5", 1.0),
            ("1e0", 1.0),
            ("25e-1", 2.0),
            ("0.15E+1", 1.0),
            ("-1.99999999999999999999", -1.0),
            ("1e20", 1e20),
        ] {
            assert_eq!(limit(text), Some(whole), "{text}");
        }
        let negative = limit("-0.99999999999999999999e0").unwrap();
        assert!(negative == 0.0 && negative.is_sign_negative());
    }

    #[test]
    fn the_text_is_read_from_the_bytes_sent() {
        // A leading zero only parses with the numbers rewritten.
        let mut value = serde_json::json!({"Zzz": 1, "Limit": 0.99999999999999999999});
        truncate_limit(
            br#"{"Zzz": 01, "Limit" : 00.99999999999999999999}"#,
            &mut value,
        )
        .unwrap();
        assert_eq!(value["Limit"].as_f64(), Some(0.0));
        // The last member of that name, and never one in a nested object.
        let body = r#"{"Limit":5.5,"x":{"Limit":7.5},"Limit":1.99999999999999999999}"#;
        assert_eq!(read(body), Some(1.0));
        let body = r#"{"s":"\"Limit\":9.5,","Limit":2.5}"#;
        assert_eq!(read(body), Some(2.0));
        // A name written with escapes is read by what it spells.
        assert_eq!(
            read(r#"{"Li\u006dit":1.99999999999999999999E0}"#),
            Some(1.0)
        );
        assert_eq!(read(r#"{"Limit":1.5,"\u004cimit":0.5}"#), Some(0.0));
        // Escapes that spell other names, or none, do not match.
        assert_eq!(read(r#"{"Li\u006d":1.5,"Limit":2.5}"#), Some(2.0));
        assert_eq!(read(r#"{"Limit\u0000":1.5,"Limit":2.5}"#), Some(2.0));
        assert_eq!(read(r#"{"Limi\t":1.5,"Limit":2.5}"#), Some(2.0));
        assert_eq!(read(r#"{"Li\u006dit":1.5,"Limit":2.5}"#), Some(2.0));
        let int: Value = serde_json::from_str(r#"{"Limit":7}"#).unwrap();
        let mut kept = int.clone();
        truncate_limit(br#"{"Limit":7}"#, &mut kept).unwrap();
        assert_eq!(kept, int);
    }
}
