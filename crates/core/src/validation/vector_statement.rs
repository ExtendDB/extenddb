// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The vector check of a value a PartiQL `UPDATE` assigns to a vector
//! attribute, in the words of the statement surface.
//!
//! DynamoDB checks the value as `UpdateItem` checks a value placeholder, and
//! answers the statement with its own text: a prefix, a type error that names
//! the actual type, a full stop before `IndexName` in the type and size
//! errors, and an out-of-range component written as the number was given.
//! Measured in us-east-1 on 14 Dec 2026, each request twice, in
//! ExecuteStatement, BatchExecuteStatement and ExecuteTransaction, on a
//! missing item, with a WHERE that fails and with one that passes. The
//! engine gives this text as the error of ExecuteStatement and of a
//! BatchExecuteStatement response, and as the message of the member's
//! `ValidationError` cancellation reason in ExecuteTransaction.
//!
//! Pure synchronous Rust: no async, no I/O.

use crate::error::DynamoDbError;
use crate::types::{AttributeValue, VectorIndexKeyInfo};

use super::vector_item::attribute_type_token;

/// The prefix of every statement refusal of a vector value.
const PREFIX: &str =
    "One or more parameter values are not valid. One or more parameter values were invalid . ";

/// The refusal of a statement that assigns `value` to the vector attribute
/// of `index`, or `None` when `value` is a vector of the index. `given` is
/// the value as the request sent it, when the request sent it as a
/// parameter: an out-of-range component is written from its text there,
/// because reading a number drops its scale.
#[must_use]
pub fn statement_vector_refusal(
    value: &AttributeValue,
    given: Option<&serde_json::Value>,
    index: &VectorIndexKeyInfo,
) -> Option<DynamoDbError> {
    refusal(value, given, index)
        .map(|body| DynamoDbError::ValidationException(format!("{PREFIX}{body}")))
}

/// The text after [`PREFIX`] for a `value` that `index` does not accept.
fn refusal(
    value: &AttributeValue,
    given: Option<&serde_json::Value>,
    index: &VectorIndexKeyInfo,
) -> Option<String> {
    let attr = &index.vector_attribute_name;
    let index_name = &index.index_name;
    let AttributeValue::L(elements) = value else {
        return Some(format!(
            "Invalid type for parameter {attr}, Expected: L, Actual: {}. IndexName: {index_name}",
            attribute_type_token(value)
        ));
    };
    if elements.len() != index.dimensions as usize {
        return Some(format!(
            "Invalid size for parameter {attr}, Expected: {}, Actual: {}. IndexName: {index_name}",
            index.dimensions,
            elements.len()
        ));
    }
    elements
        .iter()
        .enumerate()
        .find_map(|(position, element)| match element {
            AttributeValue::N(number) => {
                let representable =
                    matches!(number.parse::<f32>(), Ok(parsed) if parsed.is_finite());
                (!representable).then(|| {
                    let text = given
                        .and_then(|given| given.get("L")?.get(position)?.get("N")?.as_str())
                        .unwrap_or(number);
                    format!(
                        "Invalid value for parameter {attr}[{position}], Value: {} is outside \
                         valid range [-3.4028235E38, 3.4028235E38]. IndexName: {index_name}",
                        decimal_text(text)
                    )
                })
            }
            other => Some(format!(
                "Invalid type for parameter {attr}[{position}], Expected: 32-bit floating point \
                 number, Actual: {}. IndexName: {index_name}",
                attribute_type_token(other)
            )),
        })
}

/// `number` written as the statement refusal writes it: the digits as given,
/// leading zeros dropped, in plain form when the number has no exponent
/// left after its fraction digits (`1000`, `400.0`) and otherwise as one
/// digit, the others after a point, and a signed exponent (`3.50E+38` for
/// `3.50E38`, `3.5E+38` for `35E37`, `4E+38` for `0.4e39`). Text that does
/// not read as a number is returned as given.
fn decimal_text(number: &str) -> String {
    let (sign, rest) = match number.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", number.strip_prefix('+').unwrap_or(number)),
    };
    let (mantissa, exponent) = match rest.find(['e', 'E']) {
        Some(at) => (&rest[..at], &rest[at + 1..]),
        None => (rest, "0"),
    };
    let Ok(exponent) = exponent.parse::<i64>() else {
        return number.to_owned();
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{whole}{fraction}");
    if all.is_empty() || !all.bytes().all(|b| b.is_ascii_digit()) {
        return number.to_owned();
    }
    let digits = match all.trim_start_matches('0') {
        "" => "0",
        trimmed => trimmed,
    };
    let Ok(fraction_len) = i64::try_from(fraction.len()) else {
        return number.to_owned();
    };
    let Ok(digit_count) = i64::try_from(digits.len()) else {
        return number.to_owned();
    };
    let scale = fraction_len - exponent;
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let adjusted = digit_count - 1 - scale;
    if scale > 0 && adjusted >= -6 {
        let Ok(point) = usize::try_from(scale) else {
            return number.to_owned();
        };
        return if digits.len() > point {
            let (int, frac) = digits.split_at(digits.len() - point);
            format!("{sign}{int}.{frac}")
        } else {
            format!("{sign}0.{}{digits}", "0".repeat(point - digits.len()))
        };
    }
    let (first, others) = digits.split_at(1);
    let point = if others.is_empty() { "" } else { "." };
    let exponent_sign = if adjusted >= 0 { "+" } else { "" };
    format!("{sign}{first}{point}{others}E{exponent_sign}{adjusted}")
}

#[cfg(test)]
#[path = "vector_statement_tests.rs"]
mod tests;
