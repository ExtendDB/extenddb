// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The size the service gives a secondary index key value.
//!
//! It is the item size accounting of `types::attribute_value_size` (a set,
//! list or map by its whole size) except for numbers: the service keeps the
//! significant digits of a number in base 100, two decimal digits to a byte,
//! with the pairs aligned on the decimal point, beside one byte for the
//! exponent and one more for a negative number:
//!
//! ```text
//! 1 + digit pairs from the first nonzero pair to the last + 1 if negative
//! ```
//!
//! So `15` is 2 bytes and `150` (`01 50`) is 3; `1500` is 2 and `15000` is 3;
//! `0.15` is 2 and `1.5` (`01 . 50`) and `0.015` (`. 01 50`) are 3; `1E125` is
//! 2. A zero pair between two nonzero pairs counts (`1010` is 3, `100.5` is 4).
//! Zero is 1 byte however it is spelled, and is never negative (`-0` is 1).
//! No number is over 21 bytes: a negative number of 20 pairs is 21, like a
//! positive one. Measured in us-east-1 on 2026-12-13 by the size the service
//! reports for the value of a multi-attribute index key (73 values, two runs,
//! including 38-digit values, exponents and negatives).

use crate::types::AttributeValue;

/// The size of `value` as a secondary index key value.
pub(super) fn key_value_size(value: &AttributeValue) -> usize {
    match value {
        AttributeValue::S(s) => s.len(),
        AttributeValue::N(n) => number_size(n),
        AttributeValue::B(b) => b.len(),
        AttributeValue::Bool(_) | AttributeValue::Null => 1,
        AttributeValue::L(list) => 3 + list.iter().map(|v| key_value_size(v) + 1).sum::<usize>(),
        AttributeValue::M(map) => {
            3 + map
                .iter()
                .map(|(k, v)| k.len() + key_value_size(v) + 1)
                .sum::<usize>()
        }
        AttributeValue::SS(set) => set.iter().map(String::len).sum(),
        AttributeValue::NS(set) => set.iter().map(|n| number_size(n)).sum(),
        AttributeValue::BS(set) => set.iter().map(Vec::len).sum(),
    }
}

/// The size of the number `n` (see the module documentation).
fn number_size(n: &str) -> usize {
    let (negative, body) = match n.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, n.strip_prefix('+').unwrap_or(n)),
    };
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(pos) => (&body[..pos], body[pos + 1..].parse::<i64>().unwrap_or(0)),
        None => (body, 0),
    };
    let (int_text, frac_text) = match mantissa.find('.') {
        Some(pos) => (&mantissa[..pos], &mantissa[pos + 1..]),
        None => (mantissa, ""),
    };
    // The power of ten of the first digit; each later digit is one lower.
    let top = i64::try_from(int_text.len())
        .unwrap_or(i64::MAX)
        .saturating_sub(1)
        .saturating_add(exponent);
    let mut powers = int_text
        .bytes()
        .chain(frac_text.bytes())
        .zip(0_i64..)
        .filter(|(d, _)| (b'1'..=b'9').contains(d))
        .map(|(_, i)| top.saturating_sub(i));
    let Some(first) = powers.next() else {
        return 1;
    };
    let last = powers.last().unwrap_or(first);
    let pairs = first.div_euclid(2).saturating_sub(last.div_euclid(2)) + 1;
    let size = 1 + usize::try_from(pairs).unwrap_or(usize::MAX) + usize::from(negative);
    // 38 significant digits span at most 20 pairs, and a negative number of
    // 20 pairs takes no extra byte: no number is over 21 bytes.
    size.min(21)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn number_size_counts_digit_pairs_aligned_on_the_point() {
        // Each figure measured against the service (us-east-1, 2026-12-13, two
        // runs): the size it reports for the value of a multi-attribute index
        // key.
        for (literal, bytes) in [
            ("150", 3),
            ("15000", 3),
            ("-1.5E+10", 4),
            ("0.015", 3),
            ("15", 2),
            ("1500", 2),
            ("1.5E+10", 3),
            ("1.5E-10", 3),
            ("-1.5E-10", 4),
            ("-150", 4),
            ("-0.015", 4),
            ("0.0015", 2),
            ("12E+1", 3),
            ("123E+1", 3),
            ("10100", 3),
            ("-500", 3),
            ("00012", 2),
            ("1.50", 3),
            ("1E+124", 2),
            ("1E-129", 2),
            ("-1E-130", 3),
            ("-123456789012", 8),
            ("12345678901234567890123456789012345678", 20),
            ("-12345678901234567890123456789012345678", 21),
            ("1234567890123456789012345678901234567.8", 21),
            ("0.12345678901234567890123456789012345678", 20),
            ("-9.9999999999999999999999999999999999999E+125", 21),
            ("-1234567890123456789012345678901234567.8", 21),
            ("-1.2345678901234567890123456789012345678", 21),
            ("1.2345678901234567890123456789012345678", 21),
            ("-0.12345678901234567890123456789012345678", 21),
            ("0.0", 1),
        ] {
            assert_eq!(number_size(literal), bytes, "literal {literal}");
        }
    }

    #[test]
    fn a_nested_number_takes_the_key_size() {
        let mut map = std::collections::BTreeMap::new();
        map.insert("a".to_owned(), AttributeValue::N("150".to_owned()));
        // 3 + ("a" 1 + 3 + 1); 3 + (3 + 1); 3 + 3.
        assert_eq!(key_value_size(&AttributeValue::M(map)), 8);
        assert_eq!(
            key_value_size(&AttributeValue::L(vec![AttributeValue::N("150".into())])),
            7
        );
        assert_eq!(
            key_value_size(&AttributeValue::NS(
                ["150".to_owned(), "15000".to_owned()].into()
            )),
            6
        );
    }
}
