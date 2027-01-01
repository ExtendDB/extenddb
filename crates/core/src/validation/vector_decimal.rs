// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Exact decimal range enforcement (`[-3.4028235E38, 3.4028235E38]`) for
//! vector components alongside finite 32-bit float conversion.

const VECTOR_COMPONENT_BOUND_DIGITS: [u8; 8] = *b"34028235";
const VECTOR_COMPONENT_MAX_ORDER: i128 = 38;

/// Parses one vector component, enforcing both finite `f32` conversion and the
/// service's inclusive decimal bound `[-3.4028235E38, 3.4028235E38]`.
pub(super) fn parse_vector_component_strict(number: &str) -> Option<f32> {
    let parsed = number.parse::<f32>().ok().filter(|v| v.is_finite())?;
    within_vector_decimal_bound(number).then_some(parsed)
}

/// Returns `true` when the finite decimal `number` has magnitude `<= 3.4028235E38`.
fn within_vector_decimal_bound(number: &str) -> bool {
    let unsigned = number.strip_prefix(['+', '-']).unwrap_or(number);
    let (mantissa, exponent_str) = match unsigned.split_once(['e', 'E']) {
        Some((m, e)) => (m, Some(e)),
        None => (unsigned, None),
    };
    let (int_part, frac_part) = match mantissa.split_once('.') {
        Some((i, f)) => (i, f),
        None => (mantissa, ""),
    };
    if !int_part
        .bytes()
        .chain(frac_part.bytes())
        .any(|b| b.is_ascii_digit())
    {
        return false;
    }
    if !int_part
        .bytes()
        .chain(frac_part.bytes())
        .all(|b| b.is_ascii_digit())
    {
        return false;
    }
    if let Some(exp) = exponent_str {
        let exp_digits = exp.strip_prefix(['+', '-']).unwrap_or(exp);
        if exp_digits.is_empty() || !exp_digits.bytes().all(|b| b.is_ascii_digit()) {
            return false;
        }
    }

    let mut digits = int_part.bytes().chain(frac_part.bytes());
    let mut leading_zeros: usize = 0;
    let Some(first_non_zero) = digits.find(|&b| {
        if b == b'0' {
            leading_zeros += 1;
            false
        } else {
            true
        }
    }) else {
        return true;
    };

    let Some(exp) = exponent_str else {
        return compare_vector_decimal_order(
            int_part.len(),
            leading_zeros,
            0,
            first_non_zero,
            digits,
        );
    };
    if let Ok(exp10) = exp.parse::<i128>() {
        return compare_vector_decimal_order(
            int_part.len(),
            leading_zeros,
            exp10,
            first_non_zero,
            digits,
        );
    }
    // Non-zero mantissa whose exponent overflowed i128: negative is < 1, positive is > 3.4028235E38.
    exp.starts_with('-')
}

fn compare_vector_decimal_order(
    int_len: usize,
    leading_zeros: usize,
    exp10: i128,
    first_non_zero: u8,
    rest_digits: impl Iterator<Item = u8>,
) -> bool {
    let Ok(int_len) = i128::try_from(int_len) else {
        return false;
    };
    let Ok(leading_zeros) = i128::try_from(leading_zeros) else {
        return false;
    };
    let Some(order) = int_len
        .checked_sub(1)
        .and_then(|v| v.checked_sub(leading_zeros))
        .and_then(|v| v.checked_add(exp10))
    else {
        return false;
    };
    if order < VECTOR_COMPONENT_MAX_ORDER {
        return true;
    }
    if order > VECTOR_COMPONENT_MAX_ORDER {
        return false;
    }
    let mut sig = std::iter::once(first_non_zero).chain(rest_digits);
    for bound in VECTOR_COMPONENT_BOUND_DIGITS {
        let digit = sig.next().unwrap_or(b'0');
        if digit != bound {
            return digit < bound;
        }
    }
    sig.all(|d| d == b'0')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_bound_accepts_boundary_and_rejects_excess_digits() {
        for accepted in [
            "0",
            "-0.0",
            "0E500",
            "3.4028235E38",
            "-3.4028235E38",
            "0.34028235E39",
            ".34028235E39",
            "340282350000000000000000000000000000000",
            "3.4028235000E38",
        ] {
            assert!(
                parse_vector_component_strict(accepted).is_some(),
                "{accepted}"
            );
        }

        for rejected in [
            "3.40282356E38",
            "-3.40282356E38",
            "0.340282356E39",
            ".340282356E39",
            "3.4028235000000000000000000000000000001E38",
        ] {
            assert!(
                parse_vector_component_strict(rejected).is_none(),
                "{rejected}"
            );
        }
    }

    #[test]
    fn decimal_bound_handles_i128_exponent_overflow() {
        assert!(within_vector_decimal_bound(
            "1E-9999999999999999999999999999999999999999"
        ));
        assert!(!within_vector_decimal_bound(
            "1E9999999999999999999999999999999999999999"
        ));
        assert!(!within_vector_decimal_bound(
            "1E+9999999999999999999999999999999999999999"
        ));
        assert_eq!(
            parse_vector_component_strict("1E-9999999999999999999999999999999999999999"),
            Some(0.0)
        );
    }
}
