// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! PartiQL number conversion: number literals in a statement and `N` values in
//! the request `Parameters`.
//!
//! The service reads a PartiQL number the way a Java `BigDecimal` reads a
//! string, then applies the item number rules to the result. Three
//! consequences differ from the classic data-plane number check
//! (`validation::number`), which is why this module exists instead of reusing
//! it (measured 2026-11-02, the third on 2026-11-11 and 2026-11-23):
//!
//! - A number whose exponent does not fit a 32-bit integer, or whose scale
//!   (digits after the point less the exponent) does not, cannot be converted
//!   at all: `1e2147483648`, `1e99999999999`, `1e-2147483648` and
//!   `1.5e-2147483647`. A parameter answers "The parameter cannot be converted
//!   to a numeric value: <text>" and a literal answers the parse-error prefix
//!   with nothing after it.
//! - The magnitude check works on precision minus scale in 32-bit arithmetic,
//!   which wraps: `1e2147483647` converts and is then reported as an
//!   underflow, not an overflow.
//! - The magnitude range is checked before the 38-digit limit: forty digits
//!   with the exponent 200 are an overflow, where the classic check reports
//!   the digit count.
//!
//! A literal that converts but breaks a number rule gets the rule's message
//! with the position inside the value appended (`under root`, `under root.x`,
//! `under root[1]`); a parameter gets the bare message.
//!
//! A zero written with a decimal point or an exponent (`0.0`, `.0`, `0e0`)
//! with a minus sign before it is a negative zero decimal. The service
//! refuses it as a literal and takes it as a parameter, which it stores as 0
//! (measured 2026-11-05). The parser reports the literal, since it knows
//! the signs (see [`is_zero_decimal`]).

use crate::types::AttributeValue;
use crate::validation::number::{is_long_zero, normalize_number};

use super::ast::Operand;
use super::lexer::{Token, TokenKind};
use super::parse_error;
use super::parser::ParseError;

/// The item number rule messages, in the service's words.
pub const OVERFLOW_MESSAGE: &str =
    "Number overflow. Attempting to store a number with magnitude larger than supported range";
pub const UNDERFLOW_MESSAGE: &str =
    "Number underflow. Attempting to store a number with magnitude smaller than supported range";
pub const TOO_MANY_DIGITS_MESSAGE: &str =
    "Attempting to store more than 38 significant digits in a Number";
/// A parameter whose `N` text cannot be read as a number. The text is
/// appended after `": "` unless it is empty.
pub const UNCONVERTIBLE_PARAMETER_MESSAGE: &str =
    "The parameter cannot be converted to a numeric value";
/// A number literal that is a negative zero decimal. The position inside the
/// value and the span of the number are appended (see
/// [`negative_zero_refusal`]).
pub const NEGATIVE_ZERO_MESSAGE: &str = "Negative zero decimal is not supported";

const MAX_SIGNIFICANT_DIGITS: usize = 38;
/// Largest precision minus scale a number may have (`9.99...E+125`).
const MAX_MAGNITUDE: i64 = 126;
/// Smallest precision minus scale a non-zero number may have (`1E-130`).
const MIN_MAGNITUDE: i64 = -129;
/// At most this many exponent digits remain once leading zeros are skipped.
const MAX_EXPONENT_DIGITS: usize = 10;

/// Why a number text was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberProblem {
    /// The text cannot be read as a number at all.
    Unconvertible,
    /// More than 38 significant digits.
    TooManyDigits,
    /// Magnitude above `9.99...E+125`.
    Overflow,
    /// Magnitude below `1E-130`, including the 32-bit wrap of a huge exponent.
    Underflow,
}

impl NumberProblem {
    /// The bare message for the problem. A literal that cannot be converted is
    /// reported as a parse failure instead, and a parameter's text is appended
    /// to the unconvertible message by [`parameter_message`].
    #[must_use]
    pub fn rule_message(self) -> &'static str {
        match self {
            NumberProblem::Unconvertible => UNCONVERTIBLE_PARAMETER_MESSAGE,
            NumberProblem::TooManyDigits => TOO_MANY_DIGITS_MESSAGE,
            NumberProblem::Overflow => OVERFLOW_MESSAGE,
            NumberProblem::Underflow => UNDERFLOW_MESSAGE,
        }
    }
}

/// A number as the decimal reader holds it: the digits as written (sign and
/// point removed) and a 32-bit scale, so the value is `digits * 10^-scale`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Decimal {
    digits: String,
    scale: i32,
}

/// Read `text` with the decimal reader's rules: an optional sign, digits with at
/// most one point (at least one digit), then an optional `e`/`E`, optional
/// sign and exponent digits running to the end of the text. The exponent and
/// the resulting scale must each fit a 32-bit integer. `None` when the text
/// cannot be converted.
fn read_decimal(text: &str) -> Option<Decimal> {
    let bytes = text.as_bytes();
    let mut i = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let mut digits = String::new();
    let mut fraction_digits: i64 = 0;
    let mut seen_point = false;
    let mut exponent: i64 = 0;
    while i < bytes.len() {
        match bytes[i] {
            c @ b'0'..=b'9' => {
                digits.push(char::from(c));
                if seen_point {
                    fraction_digits += 1;
                }
            }
            b'.' if !seen_point => seen_point = true,
            b'e' | b'E' => {
                exponent = read_exponent(&bytes[i + 1..])?;
                break;
            }
            _ => return None,
        }
        i += 1;
    }
    if digits.is_empty() {
        return None;
    }
    let scale = i32::try_from(fraction_digits - exponent).ok()?;
    Some(Decimal { digits, scale })
}

/// The exponent digits after `e`: an optional sign, then digits to the end of
/// the text. Leading zeros are skipped while more than ten digits remain, and
/// at most ten may be left; the value must fit a 32-bit integer.
fn read_exponent(rest: &[u8]) -> Option<i64> {
    let (negative, mut digits) = match rest.first() {
        Some(b'-') => (true, &rest[1..]),
        Some(b'+') => (false, &rest[1..]),
        _ => (false, rest),
    };
    if digits.is_empty() {
        return None;
    }
    while digits.len() > MAX_EXPONENT_DIGITS && digits[0] == b'0' {
        digits = &digits[1..];
    }
    if digits.len() > MAX_EXPONENT_DIGITS {
        return None;
    }
    let mut value: i64 = 0;
    for &c in digits {
        if !c.is_ascii_digit() {
            return None;
        }
        value = value * 10 + i64::from(c - b'0');
    }
    let value = if negative { -value } else { value };
    i32::try_from(value).ok()?;
    Some(value)
}

/// Check a number text against the conversion and the item number rules.
///
/// # Errors
///
/// Returns the first rule the text breaks: it cannot be converted, then the
/// magnitude range, then more than 38 significant digits.
pub fn check_number(text: &str) -> Result<(), NumberProblem> {
    let decimal = read_decimal(text).ok_or(NumberProblem::Unconvertible)?;
    let significant = decimal.digits.trim_start_matches('0');
    if significant.is_empty() {
        // A zero of 19 or more characters is accepted at any scale (see
        // [`is_zero_past_the_scale`]), and so is one without an exponent. One
        // with an exponent is range checked on its exponent less its fraction
        // digits, as the service does in PartiQL and in `PutItem`: `0E126` is
        // an overflow, `0E-131` and `0.0E-130` an underflow, `0E125` and
        // `0E-130` are zero. It counts as one digit, as the item check does.
        if is_zero_past_the_scale(text) || !text.contains(['e', 'E']) {
            return Ok(());
        }
        // Measured 2026-12-07: `0E2147483646`, `0E2147483647` and
        // `0.0E2147483647` are a `Number underflow`, where `0E126` is an
        // overflow. The exponent of the normalized form, the magnitude plus
        // one, wraps in 32 bits there, as the nonzero rule below does.
        if 2 - i64::from(decimal.scale) > i64::from(i32::MAX) {
            return Err(NumberProblem::Underflow);
        }
        let magnitude = 1 - i64::from(decimal.scale);
        if magnitude > MAX_MAGNITUDE {
            return Err(NumberProblem::Overflow);
        }
        if magnitude < MIN_MAGNITUDE {
            return Err(NumberProblem::Underflow);
        }
        return Ok(());
    }
    // Precision (digits from the first non-zero one) minus scale. The service
    // reports an underflow from `i32::MAX` up, as a 32-bit wrap of this value
    // plus one would: 2147483647 gets the underflow text and 2147483646 the
    // overflow text (measured 2026-12-14, twice each).
    let precision = i64::try_from(significant.len()).unwrap_or(i64::MAX);
    let magnitude = precision.saturating_sub(i64::from(decimal.scale));
    if magnitude >= i64::from(i32::MAX) {
        return Err(NumberProblem::Underflow);
    }
    if magnitude > MAX_MAGNITUDE {
        return Err(NumberProblem::Overflow);
    }
    if magnitude < MIN_MAGNITUDE {
        return Err(NumberProblem::Underflow);
    }
    if significant.trim_end_matches('0').len() > MAX_SIGNIFICANT_DIGITS {
        return Err(NumberProblem::TooManyDigits);
    }
    Ok(())
}

/// Whether `text` is a zero written with 19 or more characters, at any
/// exponent that converts (see [`is_long_zero`]), such as a Java `BigDecimal`
/// zero of scale 200 written out. PartiQL reads it as `0`: the service answers
/// a PartiQL `INSERT` of it, and a `SELECT`, `UPDATE` or `DELETE` that holds
/// it, as it answers `0` (measured 2026-12-07, us-east-1, a literal and a
/// parameter: `0.` and 131 or 140 zeros, `00000000000000E-131`,
/// `0.000000000000E-119`). A zero of 18 characters or fewer with an exponent
/// (`0E126`, `0E-131`) is range checked by [`check_number`], as the service
/// does in PartiQL and in `PutItem`. An exponent that does not fit in 32 bits
/// is left to [`check_number`]: its answer for a long zero was not measured.
pub(crate) fn is_zero_past_the_scale(text: &str) -> bool {
    is_long_zero(text) && read_decimal(text).is_some()
}

/// The value a number set member reads as in PartiQL, for the check of a
/// repeated member: `0` for a zero past the scale (see
/// [`is_zero_past_the_scale`]), the normalized text otherwise, and the text
/// as written when it is not a number (another check refuses that).
pub(crate) fn member_value(text: &str) -> String {
    if is_zero_past_the_scale(text) {
        "0".to_owned()
    } else {
        normalize_number(text).unwrap_or_else(|_| text.to_owned())
    }
}

/// The text of a number literal as the statement carries on: a zero past the
/// scale is `0.0`, which keeps it a decimal zero for the negative zero check
/// and is inside the item number range. The text as written comes back
/// beside it when it was replaced, for the message of a number set that
/// lists its members as written.
pub(crate) fn literal_text(text: String) -> (String, Option<String>) {
    if is_zero_past_the_scale(&text) {
        ("0.0".to_owned(), Some(text))
    } else {
        (text, None)
    }
}

/// Whether `text`, a number with an optional sign, is a zero written with a
/// decimal point or an exponent: `0.0`, `.0`, `0.`, `00.0`, `0e0`, `0E-3`.
/// With a minus sign among the signs before it, the service refuses such a
/// literal, even when two signs cancel (measured 2026-11-05: `-0.0`, `- -0.0`,
/// `+-0.0`, `-(0.0)` and `-0E-3` are refused). A zero written as an integer
/// (`-0`) and `+0.0` are taken as 0.
#[must_use]
pub(crate) fn is_zero_decimal(text: &str) -> bool {
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
        Some(at) => (&unsigned[..at], true),
        None => (unsigned, false),
    };
    let mut zeros = 0usize;
    let mut point = false;
    for c in mantissa.chars() {
        match c {
            '0' => zeros += 1,
            '.' => point = true,
            _ => return false,
        }
    }
    zeros > 0 && (point || exponent)
}

/// The refusal of a negative zero decimal at `path` inside its value
/// (`root`, `root[0]`, `root.y`; a bag member is `root`), at `at`, the
/// `line:column:length` span of the number after its signs (measured
/// 2026-11-05).
pub(crate) fn negative_zero_refusal(path: &str, at: &str) -> String {
    format!("{NEGATIVE_ZERO_MESSAGE} under key {path} at {at}")
}

/// The message for a parameter's `N` text that fails [`check_number`].
#[must_use]
pub fn parameter_message(text: &str, problem: NumberProblem) -> String {
    match problem {
        NumberProblem::Unconvertible if text.is_empty() => {
            UNCONVERTIBLE_PARAMETER_MESSAGE.to_owned()
        }
        NumberProblem::Unconvertible => format!("{UNCONVERTIBLE_PARAMETER_MESSAGE}: {text}"),
        other => other.rule_message().to_owned(),
    }
}

/// Refuse a statement whose text holds a number literal that cannot be
/// converted. The service reports it as a parse failure with nothing after the
/// prefix, ahead of any other check on the statement (measured 2026-11-02).
///
/// # Errors
///
/// Returns the parse error for the first such literal.
pub(crate) fn check_number_tokens(tokens: &[Token]) -> Result<(), ParseError> {
    for token in tokens {
        if let TokenKind::Number(text) = &token.kind
            && read_decimal(text).is_none()
        {
            return Err(unconvertible_literal());
        }
    }
    Ok(())
}

fn unconvertible_literal() -> ParseError {
    ParseError {
        message: parse_error(""),
    }
}

/// The refusal of a number literal `text` at `path` inside its value (`root`
/// for the value itself, `root.name` for a map member, `root[i]` for a list
/// element; measured 2026-11-02 for each), or `None` when the number passes.
/// The statement walks of `values` report it for each literal they meet, and
/// the parser uses it to report such a number ahead of the operator count.
pub(crate) fn literal_number_refusal(text: &str, path: &str) -> Option<String> {
    literal_number(text, path).err().map(|e| e.message)
}

/// The refusal of the first number literal in `operand` that breaks a rule,
/// or `None` when they all pass. The parser uses it to report a SET value's
/// number ahead of a sign in the clause.
pub(crate) fn operand_number_refusal(operand: &Operand) -> Option<String> {
    operand_literals(operand).err().map(|e| e.message)
}

fn operand_literals(operand: &Operand) -> Result<(), ParseError> {
    match operand {
        Operand::Literal(value) => value_numbers(value, &mut "root".to_owned()),
        Operand::Arith(left, _, right) => {
            operand_literals(left)?;
            operand_literals(right)
        }
        Operand::Function(_, args) => args.iter().try_for_each(operand_literals),
        Operand::Parameter(_) | Operand::Path(_) => Ok(()),
    }
}

fn value_numbers(value: &AttributeValue, path: &mut String) -> Result<(), ParseError> {
    match value {
        AttributeValue::N(text) => literal_number(text, path),
        AttributeValue::NS(members) => members.iter().try_for_each(|n| literal_number(n, path)),
        AttributeValue::L(items) => {
            for (index, item) in items.iter().enumerate() {
                let len = path.len();
                path.push_str(&format!("[{index}]"));
                value_numbers(item, path)?;
                path.truncate(len);
            }
            Ok(())
        }
        AttributeValue::M(members) => {
            for (name, member) in members {
                let len = path.len();
                path.push('.');
                path.push_str(name);
                value_numbers(member, path)?;
                path.truncate(len);
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn literal_number(text: &str, path: &str) -> Result<(), ParseError> {
    match check_number(text) {
        Ok(()) => Ok(()),
        Err(NumberProblem::Unconvertible) => Err(unconvertible_literal()),
        Err(problem) => Err(ParseError {
            message: format!("{} under {path}", problem.rule_message()),
        }),
    }
}

#[cfg(test)]
mod tests;
