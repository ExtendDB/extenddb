// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The length bounds of the `IndexName` of a `Query`, `Scan` or
//! `SearchVectors`.
//!
//! The service counts the name in characters (code points): two `U+00E9` or
//! two `U+1F600` characters are below 3, and 128 `U+1F600` characters pass
//! the bounds and fail the pattern. A name that breaks a bound gets the bound's
//! clause alone, without the value and with no pattern clause, ahead of the
//! `TableName` pattern and ARN checks (measured in us-east-1 on 10 Dec 2026,
//! each request twice, on `Query`, on `Scan` and on `SearchVectors`). A
//! member of the wrong JSON type is answered ahead of the length.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{QueryInput, ScanInput};
use serde_json::Value;

use crate::query_key_values::{shape_fault_first, unreadable::readable_for_shape_check};

const MIN: usize = 3;
const MAX: usize = 255;

/// Refuse the `IndexName` of a `Query` (or of a `Scan` when `scan` is set)
/// that [`check_index_name_length`] refuses, unless a member of `body` has the
/// wrong JSON type, whose `SerializationException` is the answer instead.
///
/// # Errors
///
/// The length's `ValidationException`, or the shape fault ahead of it.
pub fn check_read_index_name(body: &Value, scan: bool) -> Result<(), DynamoDbError> {
    let Some(name) = body.get("IndexName").and_then(Value::as_str) else {
        return Ok(());
    };
    // An empty AttributesToGet or a Limit below 1 beside the bad name is
    // reported with it, in one answer.
    if !scan {
        crate::query_key_values::input_faults::limit_and_attributes_to_get(body)?;
    }
    check_index_name_length(name).map_err(|length| {
        let mut body = readable_for_shape_check(body).into_owned();
        // The service answers a missing or null TableName with a
        // ValidationException, so it is not read as a shape fault here.
        if body.get("TableName").is_none_or(Value::is_null) {
            body["TableName"] = Value::from("t");
        }
        if scan {
            shape_fault_first::<ScanInput>(&body, length)
        } else {
            shape_fault_first::<QueryInput>(&body, length)
        }
    })
}

/// Refuse an `IndexName` shorter than 3 or longer than 255 characters.
///
/// # Errors
///
/// `ValidationException` with the service's text for the bound `name` breaks.
pub fn check_index_name_length(name: &str) -> Result<(), DynamoDbError> {
    match index_name_length_clause(name) {
        None => Ok(()),
        Some(clause) => Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: {clause}"
        ))),
    }
}

/// The clause of an `IndexName` outside its length bounds, or `None`.
pub(crate) fn index_name_length_clause(name: &str) -> Option<String> {
    let bound = index_name_bound(name)?;
    Some(format!(
        "Value at 'IndexName' failed to satisfy constraint: Member must have length {bound}"
    ))
}

/// The bound `name` breaks, worded as in the service's constraint text.
pub(crate) fn index_name_bound(name: &str) -> Option<String> {
    let length = name.chars().count();
    if length < MIN {
        Some(format!("greater than or equal to {MIN}"))
    } else if length > MAX {
        Some(format!("less than or equal to {MAX}"))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SHORT: &str = "1 validation error detected: Value at 'IndexName' failed to satisfy \
                         constraint: Member must have length greater than or equal to 3";
    const LONG: &str = "1 validation error detected: Value at 'IndexName' failed to satisfy \
                        constraint: Member must have length less than or equal to 255";

    fn refusal(name: &str) -> Option<String> {
        match check_index_name_length(name) {
            Ok(()) => None,
            Err(DynamoDbError::ValidationException(m)) => Some(m),
            Err(other) => panic!("unexpected error {other:?}"),
        }
    }

    #[test]
    fn a_name_is_counted_in_characters() {
        for name in ["", "g", "gg", "a*", "\u{e9}\u{e9}", "\u{1F600}\u{1F600}"] {
            assert_eq!(refusal(name).as_deref(), Some(SHORT), "{name:?}");
        }
        let long = [
            "g".repeat(256),
            "g".repeat(1024),
            "*".repeat(256),
            "\u{1F600}".repeat(256),
        ];
        for name in &long {
            assert_eq!(refusal(name).as_deref(), Some(LONG), "{}", name.len());
        }
        let within = [
            "ggg".to_owned(),
            "g".repeat(255),
            "\u{e9}".repeat(3),
            "\u{1F600}".repeat(128),
        ];
        for name in &within {
            assert_eq!(refusal(name), None, "{}", name.len());
        }
    }

    #[test]
    fn a_member_of_the_wrong_json_type_is_answered_ahead_of_the_length() {
        let shape = |body: Value, scan: bool| match check_read_index_name(&body, scan) {
            Err(DynamoDbError::SerializationException(_)) => true,
            Err(DynamoDbError::ValidationException(m)) => {
                assert_eq!(m, SHORT);
                false
            }
            other => panic!("unexpected {other:?}"),
        };
        for scan in [false, true] {
            let base = json!({ "TableName": "t", "IndexName": "gg" });
            assert!(!shape(base.clone(), scan));
            for (member, value) in [
                ("Limit", json!("x")),
                ("ConsistentRead", json!("x")),
                ("TableName", json!(5)),
                ("ExclusiveStartKey", json!("x")),
            ] {
                let mut body = base.clone();
                body[member] = value;
                assert!(shape(body, scan), "{member} scan={scan}");
            }
            // These rows pin ExtendDB's valueless clause. The service answers
            // other messages for them (#2046).
            for (member, value) in [
                ("ConsistentRead", json!("true")),
                ("TableName", Value::Null),
            ] {
                let mut body = base.clone();
                body[member] = value;
                assert!(!shape(body, scan), "{member} scan={scan}");
            }
            // A Query lists the name and a Limit below 1 together, as the
            // service does (measured 2026-12-18); a Scan keeps the one clause.
            let mut low = base.clone();
            low["Limit"] = json!(0);
            if scan {
                assert!(!shape(low, scan));
            } else {
                let Err(DynamoDbError::ValidationException(both)) =
                    check_read_index_name(&low, scan)
                else {
                    panic!("the name and the Limit are both refused");
                };
                assert!(both.starts_with("2 validation errors detected: Value at 'IndexName'"));
                assert!(both.ends_with("Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1"));
            }
            let no_table = json!({ "IndexName": "gg" });
            assert!(!shape(no_table.clone(), scan));
            let mut no_table_bad_limit = no_table;
            no_table_bad_limit["Limit"] = json!("x");
            assert!(shape(no_table_bad_limit, scan));
        }
        assert!(
            check_read_index_name(&json!({ "TableName": "t", "IndexName": "ggg" }), false).is_ok()
        );
    }

    #[test]
    fn a_number_member_of_a_scan_is_read_as_a_number() {
        // The service lists the valued length and pattern clauses; this pins
        // ExtendDB's valueless clause (#2046).
        for member in ["Segment", "TotalSegments"] {
            let body = json!({ "TableName": "t", "IndexName": "a*", member: 1.0 });
            let Err(DynamoDbError::ValidationException(m)) = check_read_index_name(&body, true)
            else {
                panic!("{member}");
            };
            assert_eq!(m, SHORT, "{member}");
        }
    }
}
