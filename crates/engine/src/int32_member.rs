// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Request members that the service reads as an int32, and the range
//! constraints on `Limit`, `Segment` and `TotalSegments`.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::error::validation_errors_detected;
use extenddb_core::types::saturated_int32;
use serde_json::Value;
use serde_json::value::RawValue;

/// Read a request member that the service reads as an int32, from a JSON
/// number as [`saturated_int32`] reads it (measured on the `Limit` of
/// `ExecuteStatement`, 2026-11-14, 2026-11-18 and 2026-11-20, us-east-1).
/// A number beyond the range of a double fails the parse of the request
/// body before this reader runs, where the service accepts `1e309`. A decimal
/// of 16 or more significant digits reaches this reader as the nearest
/// double; for `Scan` and `Query`, [`truncate_int32_members`] has put the
/// value of the written digits in the body ahead of it, and for
/// `ExecuteStatement` it has not (#1203).
/// A batch or transaction member's `Limit` is read but not used.
///
/// # Errors
///
/// The service's `SerializationException` for a member of another JSON type
/// (measured 2026-11-23 18:45 UTC on `Scan` and `Query` too: `Limit: "5"`,
/// `Segment: "1"`, `Limit: true` and `Limit: [1]`, each beside an invalid
/// `Select`, answer these texts; the array one has no message).
pub(crate) fn read(member: Option<&Value>) -> Result<Option<i32>, DynamoDbError> {
    let message = match member {
        None | Some(Value::Null) => return Ok(None),
        Some(Value::Number(number)) => return Ok(Some(saturated_int32(number))),
        Some(Value::String(_)) => "STRING_VALUE cannot be converted to Integer",
        Some(Value::Bool(true)) => "TRUE_VALUE cannot be converted to Integer",
        Some(Value::Bool(false)) => "FALSE_VALUE cannot be converted to Integer",
        Some(Value::Object(_)) => "Start of structure or map found where not expected",
        Some(Value::Array(_)) => "",
    };
    Err(DynamoDbError::SerializationException(message.to_owned()))
}

/// Replace each of `fields` in `body` with the int32 the service reads from
/// it (see [`read`]), so the operation's typed deserializer, which reads an
/// integer, gets the value the service uses for any JSON number the body
/// parser reads: `Limit: 1.5` reads as 1 and `Limit: 2147483648` as
/// 2147483647 (measured on `Scan` 2026-10-25, us-east-1: `Limit: 1.5`
/// returns one item and `Limit: 2147483648` is accepted). A float member
/// holds the value of its written digits by then; see
/// [`truncate_int32_members`]. A number beyond the
/// range of a double, which the service accepts, fails the body parse before
/// this runs (#1203), as [`read`] says. A null stays a null.
///
/// # Errors
///
/// [`read`]'s `SerializationException` for a member of another JSON type.
pub(crate) fn saturate(body: &mut Value, fields: &[RangeField]) -> Result<(), DynamoDbError> {
    for field in fields {
        if let Some(member) = body.get_mut(field.name)
            && let Some(value) = read(Some(member))?
        {
            *member = Value::from(value);
        }
    }
    Ok(())
}

/// The `Query` and `Scan` members the service reads as an int32.
const INT32_MEMBERS: [&str; 3] = ["Limit", "Segment", "TotalSegments"];

/// Write each decimal int32 member of a `Query` or `Scan` `value` as the
/// double of the integer the service reads from its digits. A parsed `Number`
/// holds the nearest double, so `-0.99999999999999999999` reads as -1 there
/// and as 0 in the service (measured 2026-12-31, us-east-1, each body twice:
/// a `Scan` `Segment` of it beside `TotalSegments` 2 is accepted, and
/// `Segment: -1.0` is named `-1`; measured 2026-11-24 05:41 UTC, each request
/// twice, a table that does not exist: `Limit: 0.99999999999999999999` on
/// `Scan` and `Query` answers `Value '0' at 'limit' ...`, `TotalSegments:
/// 0.99999999999999999999` answers `Value '0' at 'totalSegments' ...`, and a
/// `Query` `Limit: 2.99999999999999999999` is accepted; #1203). The member
/// stays a double, so a check of its JSON type answers as before and the
/// request stays on the older validation path (see [`Ranges::older_form`]),
/// though a refusal of #720 now names the rewritten number. [`ranges`],
/// [`read`] and [`saturate`] then give the value the service reads.
///
/// `member_texts` gives the text of each member of the request body that
/// `value` was parsed from; it is called only when a member is a decimal. An
/// integer member is left as it is, and so is an operation other than `Query`
/// and `Scan`. The server and the WebAssembly adapter call this after they
/// parse the body, before any check reads these members.
pub fn truncate_int32_members(
    operation: &str,
    value: &mut Value,
    member_texts: impl FnOnce() -> Option<HashMap<String, Box<RawValue>>>,
) {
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
    let Some(texts) = member_texts() else {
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

/// A member with a range constraint: its name in the request and in the newer
/// form of the fault, its name in the older form, and its bounds.
pub(crate) struct RangeField {
    pub(crate) name: &'static str,
    pub(crate) older_name: &'static str,
    pub(crate) min: i32,
    pub(crate) max: Option<i32>,
}

pub(crate) const LIMIT: RangeField = RangeField {
    name: "Limit",
    older_name: "limit",
    min: 1,
    max: None,
};

pub(crate) const SEGMENT: RangeField = RangeField {
    name: "Segment",
    older_name: "segment",
    min: 0,
    max: Some(999_999),
};

pub(crate) const TOTAL_SEGMENTS: RangeField = RangeField {
    name: "TotalSegments",
    older_name: "totalSegments",
    min: 1,
    max: Some(1_000_000),
};

/// The range-checked members of `Scan`, in the order the newer form reports
/// them.
pub(crate) const SCAN_RANGES: [RangeField; 3] = [LIMIT, SEGMENT, TOTAL_SEGMENTS];

/// The range-checked member of `Query`.
pub(crate) const QUERY_RANGES: [RangeField; 1] = [LIMIT];

/// A range fault: the member, the value the service reads (see
/// [`saturated_int32`]) and the constraint it fails.
pub(crate) struct RangeFault {
    pub(crate) field: &'static RangeField,
    pub(crate) value: i32,
    pub(crate) constraint: String,
}

impl RangeFault {
    /// The newer form's clause, the field capitalised and no value echoed:
    /// `Value at 'Limit' failed to satisfy constraint: Member must have value
    /// greater than or equal to 1`.
    fn newer_clause(&self) -> String {
        format!(
            "Value at '{}' failed to satisfy constraint: {}",
            self.field.name, self.constraint
        )
    }
}

/// The range members of `fields` read from `body` as the service reads them.
pub(crate) struct Ranges {
    /// Whether a member is a float or an integer outside int32. Such a member
    /// puts the request on the service's older validation path, whatever the
    /// other members hold; see `older_form_checks`.
    pub(crate) older_form: bool,
    /// Each fault, in the order of `fields`.
    pub(crate) faults: Vec<RangeFault>,
}

/// Check the range members of `fields` in `body`, each when present, whether
/// or not the others are. A member that is not a JSON number is left to the
/// shape fault check (see `shape_fault_first`).
pub(crate) fn ranges(body: &Value, fields: &'static [RangeField]) -> Ranges {
    let mut ranges = Ranges {
        older_form: false,
        faults: Vec::new(),
    };
    for field in fields {
        let Some(number) = body.get(field.name).and_then(Value::as_number) else {
            continue;
        };
        ranges.older_form |= number
            .as_i64()
            .is_none_or(|value| i32::try_from(value).is_err());
        let value = saturated_int32(number);
        let constraint = if value < field.min {
            Some(format!(
                "Member must have value greater than or equal to {}",
                field.min
            ))
        } else {
            field
                .max
                .filter(|max| value > *max)
                .map(|max| format!("Member must have value less than or equal to {max}"))
        };
        if let Some(constraint) = constraint {
            ranges.faults.push(RangeFault {
                field,
                value,
                constraint,
            });
        }
    }
    ranges
}

/// The newer form of the range faults, for a request whose range members are
/// integers inside int32 and whose values the service can read: every fault
/// in one message, in the order of the fields, `1 validation error detected:
/// Value at 'Limit' failed to satisfy constraint: Member must have value
/// greater than or equal to 1`, or `3 validation errors detected: Value at
/// 'Limit' ...; Value at 'Segment' ...; Value at 'TotalSegments' ...`
/// (measured on `Scan` 2026-10-25 and 2026-10-31, us-east-1, each request
/// twice).
pub(crate) fn newer_form(faults: &[RangeFault]) -> DynamoDbError {
    let clauses: Vec<String> = faults.iter().map(RangeFault::newer_clause).collect();
    DynamoDbError::ValidationException(validation_errors_detected(&clauses))
}

#[cfg(test)]
mod tests;
