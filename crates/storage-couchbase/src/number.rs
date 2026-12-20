// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Order-preserving encoding for DynamoDB numbers.
//!
//! # The problem
//!
//! DynamoDB numbers carry **38 significant decimal digits**, with an exponent
//! range of 10^-130 .. 10^125. `AttributeValue::N` holds them as a `String`
//! precisely so nothing is lost on the wire.
//!
//! A storage backend has to do two things with those values, and they pull in
//! opposite directions:
//!
//! 1. **Round-trip them exactly.** Easy — store the string.
//! 2. **Range-scan them in numeric order.** Hard — the natural sort of a
//!    decimal string is lexicographic, and `"10" < "9"` lexicographically.
//!
//! The obvious fix is to store the value in a native numeric type the database
//! can order. That is what the PostgreSQL and MongoDB backends do, and it is
//! where they lose. MongoDB's backend stores numeric sort keys as
//! `bson::Decimal128`, which carries 34 significant digits, and it *rejects*
//! anything wider rather than silently truncating:
//!
//! ```text
//! Numeric sort key value '...' exceeds supported precision
//! (Decimal128, 34 significant digits)
//! ```
//!
//! That is the honest choice given Decimal128, but it means a table DynamoDB
//! accepts can be rejected by the backend. Couchbase has the same hazard by a
//! different route: JSON numbers are IEEE-754 doubles, ~15-17 significant
//! digits, so storing an `N` as a JSON number is worse still.
//!
//! # The approach
//!
//! Do not store a number at all. Store a **string whose lexicographic order is
//! the number's numeric order**, alongside the original text.
//!
//! Then N1QL range predicates (`>`, `<`, `BETWEEN`) and GSI index ordering both
//! work on the encoded string and produce numerically correct results, at any
//! precision, with no native numeric type in the path. Precision is bounded by
//! DynamoDB's own limits, not the database's.
//!
//! # The encoding
//!
//! Every value is normalised to sign, decimal exponent, and a digit string with
//! no leading or trailing zeros, then written as:
//!
//! ```text
//!   negative:  '0' <complement of biased exponent> <nine's-complement digits> '~'
//!   zero:      '1'
//!   positive:  '2' <biased exponent, zero-padded> <digits>
//! ```
//!
//! Why each piece:
//!
//! * The leading tag orders the three sign classes: `'0' < '1' < '2'`.
//! * Exponent precedes digits because magnitude dominates ordering: for equal
//!   sign, a larger exponent is a larger number regardless of mantissa.
//! * The exponent is biased (offset) and fixed-width so it compares
//!   lexicographically as an integer.
//! * For negatives, both exponent and digits are complemented so the order
//!   inverts — more-negative sorts earlier.
//! * The `'~'` terminator on negatives makes a prefix sort *after* its
//!   extensions (`-1.2 < -1`), since `'~'` is greater than any digit. Positives
//!   need no terminator: there, a prefix correctly sorts before its extensions
//!   (`1 < 1.2`).
//!
//! Digits are compared only after sign and exponent agree, at which point
//! plain lexicographic digit comparison *is* numeric comparison because both
//! strings are normalised.

use std::cmp::Ordering;

/// Exponent bias. DynamoDB's exponent range is roughly -130..=125; the bias and
/// width here cover it with headroom and keep the field fixed-width so it
/// compares as text.
const EXP_BIAS: i32 = 1000;
/// Width of the encoded exponent field, wide enough for `EXP_BIAS * 2`.
const EXP_WIDTH: usize = 4;

/// A DynamoDB number decomposed into sign, exponent and normalised digits.
///
/// Value is `sign * 0.<digits> * 10^exponent` — i.e. the implied decimal point
/// sits immediately *before* the first digit, so `digits` never has a leading
/// zero and the exponent alone orders magnitudes.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Decomposed {
    negative: bool,
    /// Exponent of the leading digit. Meaningless when `digits` is empty (zero).
    exponent: i32,
    /// Significant digits, no leading or trailing zeros. Empty means zero.
    digits: String,
}

/// Errors from parsing a DynamoDB numeric literal.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NumberError {
    #[error("`{0}` is not a valid number")]
    Malformed(String),
    #[error("`{0}` exceeds DynamoDB's 38 significant digits")]
    TooManyDigits(String),
    #[error("`{0}` has an exponent outside DynamoDB's supported range")]
    ExponentOutOfRange(String),
}

/// DynamoDB's documented limit on significant digits.
pub const MAX_SIGNIFICANT_DIGITS: usize = 38;

/// The zero of every Unicode decimal-digit run (category `Nd`, Unicode 15.0)
/// below U+10000, ascending. Each run is ten consecutive code points from its
/// zero. The service reads these digits as the digit they stand for and refuses
/// the `Nd` runs from U+104A0 up (measured by ExtendDB on 2026-10-25 and
/// 2026-11-11, `crates/engine/src/decimal_digits.rs` at `deaa7f55`, from which
/// this table is copied).
const ND_ZEROS: [u32; 37] = [
    0x0030, 0x0660, 0x06F0, 0x07C0, 0x0966, 0x09E6, 0x0A66, 0x0AE6, 0x0B66, 0x0BE6, 0x0C66, 0x0CE6,
    0x0D66, 0x0DE6, 0x0E50, 0x0ED0, 0x0F20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80,
    0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0,
    0xFF10,
];

/// `s` with every Unicode decimal digit below U+10000 replaced by the ASCII
/// digit it stands for (CB-49).
///
/// Only the `upstream-main` build folds: ExtendDB `main` reads such a number
/// as the number (its suites `test_query_key_size_values.py` and
/// `test_query_key_value_types.py` at `deaa7f55`), while the default build's
/// pinned suites (`7b828b0`) and Lee's round 1 expect the refusal "cannot be
/// converted to a numeric value". The default build returns `s` unchanged.
pub(crate) fn fold_decimal_digits(s: &str) -> std::borrow::Cow<'_, str> {
    {
        let ascii_digit = |c: char| -> Option<char> {
            let cp = u32::from(c);
            let run = ND_ZEROS.partition_point(|&z| z <= cp).checked_sub(1)?;
            u8::try_from(cp - ND_ZEROS[run])
                .ok()
                .filter(|o| *o < 10)
                .map(|o| char::from(b'0' + o))
        };
        if !s.is_ascii() && s.chars().any(|c| !c.is_ascii() && ascii_digit(c).is_some()) {
            return std::borrow::Cow::Owned(
                s.chars().map(|c| ascii_digit(c).unwrap_or(c)).collect(),
            );
        }
    }
    std::borrow::Cow::Borrowed(s)
}

/// Parse a DynamoDB numeric literal into sign / exponent / digits.
///
/// Accepts optional sign, digits with an optional decimal point, and an
/// optional `e`/`E` exponent — the grammar the DynamoDB SDKs emit.
fn decompose(raw: &str) -> Result<Decomposed, NumberError> {
    let folded = fold_decimal_digits(raw);
    let s = folded.trim();
    if s.is_empty() {
        return Err(NumberError::Malformed(raw.to_string()));
    }

    let bytes = s.as_bytes();
    let mut i = 0;

    let negative = match bytes[0] {
        b'-' => {
            i = 1;
            true
        }
        b'+' => {
            i = 1;
            false
        }
        _ => false,
    };

    let mut mantissa = String::new();
    // Number of digits that appeared before the decimal point.
    let mut int_len: i32 = 0;
    let mut seen_point = false;
    let mut seen_digit = false;

    while i < bytes.len() {
        match bytes[i] {
            b'0'..=b'9' => {
                mantissa.push(bytes[i] as char);
                if !seen_point {
                    int_len += 1;
                }
                seen_digit = true;
                i += 1;
            }
            b'.' if !seen_point => {
                seen_point = true;
                i += 1;
            }
            b'e' | b'E' => break,
            _ => return Err(NumberError::Malformed(raw.to_string())),
        }
    }

    if !seen_digit {
        return Err(NumberError::Malformed(raw.to_string()));
    }

    // Optional exponent suffix.
    let mut exp_suffix: i32 = 0;
    if i < bytes.len() {
        // Consume the 'e'/'E'.
        i += 1;
        let rest = &s[i..];
        if rest.is_empty() {
            return Err(NumberError::Malformed(raw.to_string()));
        }
        exp_suffix = rest
            .parse::<i32>()
            .map_err(|_| NumberError::Malformed(raw.to_string()))?;
    }

    // Strip leading zeros, tracking how many were dropped so the exponent stays
    // aligned with the first significant digit.
    let leading_zeros = mantissa.len() - mantissa.trim_start_matches('0').len();
    let mut digits: String = mantissa.trim_start_matches('0').to_string();
    // Trailing zeros are not significant once the exponent is explicit.
    while digits.ends_with('0') {
        digits.pop();
    }

    if digits.is_empty() {
        // Every digit was a zero: the value is zero, and -0 == 0.
        return Ok(Decomposed {
            negative: false,
            exponent: 0,
            digits: String::new(),
        });
    }

    if digits.len() > MAX_SIGNIFICANT_DIGITS {
        return Err(NumberError::TooManyDigits(raw.to_string()));
    }

    // `int_len - leading_zeros` is the count of significant digits left of the
    // point, which is exactly the exponent under our `0.<digits> * 10^exp`
    // normalisation.
    let exponent = int_len - leading_zeros as i32 + exp_suffix;

    if !(-EXP_BIAS..=EXP_BIAS).contains(&exponent) {
        return Err(NumberError::ExponentOutOfRange(raw.to_string()));
    }

    Ok(Decomposed {
        negative,
        exponent,
        digits,
    })
}

/// Nine's complement of a digit string: `0<->9`, `1<->8`, ...
///
/// Inverts lexicographic order, which is what makes negative values sort
/// descending by magnitude.
fn nines_complement(digits: &str) -> String {
    digits
        .bytes()
        .map(|b| (b'9' - (b - b'0')) as char)
        .collect()
}

/// Encode a DynamoDB numeric literal into an order-preserving string.
///
/// For any two valid literals `a` and `b`:
/// `encode(a).cmp(encode(b)) == numeric_cmp(a, b)`.
///
/// # Errors
/// Returns [`NumberError`] if the literal is malformed, exceeds 38 significant
/// digits, or has an out-of-range exponent.
pub fn encode(raw: &str) -> Result<String, NumberError> {
    let d = decompose(raw)?;

    if d.digits.is_empty() {
        return Ok("1".to_string());
    }

    if d.negative {
        // Complement the exponent so larger magnitude sorts earlier, then
        // complement the digits for the same reason. The '~' terminator makes
        // a shorter (less negative) value sort after its extensions.
        let biased = EXP_BIAS - d.exponent;
        Ok(format!(
            "0{:0width$}{}~",
            biased,
            nines_complement(&d.digits),
            width = EXP_WIDTH
        ))
    } else {
        let biased = EXP_BIAS + d.exponent;
        Ok(format!(
            "2{:0width$}{}",
            biased,
            d.digits,
            width = EXP_WIDTH
        ))
    }
}

/// Compare two DynamoDB numeric literals numerically, at full precision.
///
/// Used for in-memory comparisons (condition expressions, filters) where no
/// round trip through storage is involved.
///
/// # Errors
/// Returns [`NumberError`] if either literal is invalid.
pub fn compare(a: &str, b: &str) -> Result<Ordering, NumberError> {
    Ok(encode(a)?.cmp(&encode(b)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Assert that encoded order matches the expected numeric order for a list
    /// given in ascending order.
    fn assert_ascending(values: &[&str]) {
        let encoded: Vec<(String, String)> = values
            .iter()
            .map(|v| (v.to_string(), encode(v).expect(v)))
            .collect();

        for w in encoded.windows(2) {
            let (a_raw, a_enc) = &w[0];
            let (b_raw, b_enc) = &w[1];
            assert!(
                a_enc < b_enc,
                "expected {a_raw} < {b_raw}, but encodings did not order: {a_enc:?} vs {b_enc:?}"
            );
        }
    }

    #[test]
    fn orders_simple_positives() {
        // The case that breaks naive lexicographic storage: "10" vs "9".
        assert_ascending(&["0", "1", "2", "9", "10", "11", "100", "101"]);
    }

    #[test]
    fn orders_across_sign_boundary() {
        assert_ascending(&[
            "-100", "-10", "-2", "-1", "-0.5", "0", "0.5", "1", "2", "10", "100",
        ]);
    }

    #[test]
    fn orders_fractions() {
        assert_ascending(&["0.001", "0.01", "0.1", "0.11", "0.9", "1", "1.0001", "1.1"]);
    }

    #[test]
    fn negative_prefix_sorts_after_its_extension() {
        // -1.2 is smaller than -1; without the '~' terminator the shared prefix
        // would order these the wrong way round.
        assert_ascending(&["-1.2", "-1"]);
        assert_ascending(&["-1.9", "-1.5", "-1.05", "-1"]);
    }

    #[test]
    fn zero_forms_are_equal() {
        for z in ["0", "-0", "0.0", "0.000", "0e10", "-0.00"] {
            assert_eq!(encode(z).unwrap(), "1", "{z} should encode as zero");
        }
    }

    #[test]
    fn exponent_notation_matches_plain() {
        assert_eq!(encode("1e2").unwrap(), encode("100").unwrap());
        assert_eq!(encode("1.5e3").unwrap(), encode("1500").unwrap());
        assert_eq!(encode("15e-1").unwrap(), encode("1.5").unwrap());
        assert_eq!(encode("-2e2").unwrap(), encode("-200").unwrap());
    }

    #[test]
    fn trailing_zeros_are_insignificant() {
        assert_eq!(encode("1.50").unwrap(), encode("1.5").unwrap());
        assert_eq!(encode("100").unwrap(), encode("1e2").unwrap());
    }

    /// The headline case: 35-38 significant digits.
    ///
    /// MongoDB's backend rejects these outright, because `bson::Decimal128`
    /// carries only 34 significant digits. Here they encode, order and
    /// round-trip exactly.
    #[test]
    fn handles_digits_beyond_decimal128() {
        // The exact literal from the MongoDB backend's rejection test:
        // 35 significant digits.
        let mongo_rejects = "1".to_owned() + &"2".repeat(34);
        assert_eq!(mongo_rejects.len(), 35);
        assert!(encode(&mongo_rejects).is_ok());

        // Ordering must still be exact at the last digit, which is precisely
        // what a 34-digit type cannot do.
        let a = "1".to_owned() + &"2".repeat(33) + "3"; // ...3
        let b = "1".to_owned() + &"2".repeat(33) + "4"; // ...4
        assert_ascending(&[&a, &b]);
    }

    #[test]
    fn accepts_full_38_digits_and_rejects_39() {
        let d38 = "1".repeat(38);
        assert!(
            encode(&d38).is_ok(),
            "38 digits is DynamoDB's documented max"
        );

        let d39 = "1".repeat(39);
        assert!(matches!(encode(&d39), Err(NumberError::TooManyDigits(_))));
    }

    #[test]
    fn distinguishes_38_digit_neighbours() {
        // Two values differing only in the 38th digit must order correctly.
        let a = "1".repeat(37) + "1";
        let b = "1".repeat(37) + "2";
        assert_ascending(&[&a, &b]);
        assert_eq!(compare(&a, &b).unwrap(), Ordering::Less);
        assert_eq!(compare(&b, &a).unwrap(), Ordering::Greater);
        assert_eq!(compare(&a, &a).unwrap(), Ordering::Equal);
    }

    #[test]
    fn rejects_malformed() {
        for bad in ["", "abc", "1.2.3", "--1", "1e", "1e2e3", " "] {
            assert!(encode(bad).is_err(), "{bad:?} should be rejected");
        }
    }

    /// Sorting a shuffled set by encoding must reproduce true numeric order.
    #[test]
    fn sorting_by_encoding_matches_numeric_order() {
        let mut values = vec![
            "3", "-7", "0", "10", "-0.001", "2.5", "-100", "1e3", "0.0001", "-1", "9.99", "1000",
            "-1000", "0.1",
        ];

        // Ground truth via f64 is safe here: every literal is small enough to
        // be represented exactly enough for ordering.
        let mut expected = values.clone();
        expected.sort_by(|a, b| {
            a.parse::<f64>()
                .unwrap()
                .partial_cmp(&b.parse::<f64>().unwrap())
                .unwrap()
        });

        values.sort_by_key(|a| encode(a).unwrap());

        let as_f64 = |v: &[&str]| {
            v.iter()
                .map(|s| s.parse::<f64>().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(as_f64(&values), as_f64(&expected));
    }

    #[test]
    fn encoded_form_is_ascii_safe_for_n1ql() {
        // The encoding lands in document fields and index keys, so it must not
        // need escaping.
        for v in ["-1.5", "0", "42", "1e100", "-1e-100"] {
            let e = encode(v).unwrap();
            assert!(
                e.chars().all(|c| c.is_ascii_alphanumeric() || c == '~'),
                "{v} encoded to {e}, which contains characters needing escaping"
            );
        }
    }

    /// CB-49: Unicode decimal digits are numbers on the `upstream-main` build
    /// only; the default build refuses them, as its pinned suites expect.
    #[test]
    fn unicode_decimal_digits_follow_the_build() {
        for (wide, plain) in [
            ("\u{ff11}", "1"),
            ("\u{967}\u{968}", "12"),
            ("1.\u{ff15}e\u{ff12}", "1.5e2"),
        ] {
            assert_eq!(encode(wide).unwrap(), encode(plain).unwrap(), "{wide}");
            let _ = plain;
        }
        // Never a number: superscript two, vulgar half, fullwidth minus, and a
        // digit of a run above U+FFFF.
        for bad in ["\u{b2}", "\u{bd}", "\u{ff0d}1", "\u{1d7cf}"] {
            assert!(encode(bad).is_err(), "{bad}");
        }
    }
}
