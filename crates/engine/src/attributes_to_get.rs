// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `AttributesToGet` name checks of `GetItem`, `BatchGetItem`, `Query`
//! and `Scan`.
//!
//! The service walks the list once, in list order, and refuses the first bad
//! element: an empty name, a name of more than 65535 bytes (ExtendDB reads
//! the limit from `max_attribute_name_bytes` of `[limits]`), or a name that
//! came earlier in the list. DynamoDB answered `["", ""]`, `["", "a", "a"]`
//! and `["a", "", "a"]` with the empty text, `[<65536 bytes>, "a", "a"]` with
//! the size text and `["a", "a", ""]` with the duplicate text, on all four
//! operations (Dec 2026). A `GetItem` list of one empty or oversized name gets
//! the same texts (issue #1928, 2026-12-10).
//!
//! A list whose `#_ag<i>` placeholder text is over `max_expression_length_bytes`
//! is not walked. Such a list is refused as an oversized `ProjectionExpression`
//! (or, on `Query`, as a mix), as it was before this walk, because no answer
//! of DynamoDB to a repeat in a list that long is on record.

use std::collections::HashSet;

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::validation::{AttributeNameRequestForm, check_attribute_name_size};

/// The refusal of an empty name.
const EMPTY_NAME: &str = "Empty attribute name";

/// The length of the `ProjectionExpression` the handlers build from `count`
/// names: `#_ag0, #_ag1, ...`.
fn placeholder_text_len(count: usize, limit: usize) -> usize {
    let mut len = 0_usize;
    for index in 0..count {
        if len > limit {
            break;
        }
        // `#_ag`, the digits of the index, and `, ` between two names.
        len += 4 + index.to_string().len() + if index == 0 { 0 } else { 2 };
    }
    len
}

/// Refuse the first bad name in an `AttributesToGet` list.
///
/// Names are compared as exact strings. For a repeated name, the name in the
/// text is the one whose second copy comes first in the list. A list whose
/// placeholder text is over `max_expression_length_bytes` is left to the
/// expression size check.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text for
/// the first empty, oversized or repeated name.
pub(crate) fn check_names<'a>(
    names: impl ExactSizeIterator<Item = &'a str>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if placeholder_text_len(names.len(), limits.max_expression_length_bytes)
        > limits.max_expression_length_bytes
    {
        return Ok(());
    }
    let mut seen = HashSet::new();
    for name in names {
        if name.is_empty() {
            return Err(DynamoDbError::ValidationException(EMPTY_NAME.to_owned()));
        }
        check_attribute_name_size(name, limits, AttributeNameRequestForm::AttributesToGet)?;
        if !seen.insert(name) {
            return Err(DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Duplicate value in attribute name: {name}"
            )));
        }
    }
    Ok(())
}

/// [`check_names`] on the `AttributesToGet` member of a raw request body.
///
/// A member that is not an array, or a list with an element that is not a
/// string, is left to the deserializer, so its shape fault keeps its place.
///
/// # Errors
///
/// As [`check_names`].
pub(crate) fn check_raw(body: &Value, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    let Some(Value::Array(names)) = body.get("AttributesToGet") else {
        return Ok(());
    };
    let Some(names) = names.iter().map(Value::as_str).collect::<Option<Vec<_>>>() else {
        return Ok(());
    };
    check_names(names.into_iter(), limits)
}

/// Drop an empty `ExpressionAttributeNames` map from `request` when
/// `bad_list` says its `AttributesToGet` holds a bad name (the caller's
/// [`check_raw`] failed), and return the request as it was.
///
/// The deserializer refuses an empty map (`ExpressionAttributeNames must not
/// be empty`) before a handler runs, but DynamoDB answered the bad name first
/// on `GetItem` and `Scan` (Dec 2026). The handler's name check runs on the
/// same list and refuses the request, so dropping the map never lets it
/// through. Beside a good list the map stays and keeps its refusal.
///
/// A check that runs ahead of the name check and has no record against the
/// empty map answers as it did on main. The handler passes the returned body
/// to [`refusal_ahead_of`] for that.
pub(crate) fn defer_empty_names_map(request: &mut Value, bad_list: bool) -> Option<Value> {
    let empty_map = request
        .get("ExpressionAttributeNames")
        .and_then(Value::as_object)
        .is_some_and(Map::is_empty);
    if empty_map
        && bad_list
        && let Some(fields) = request.as_object_mut()
    {
        let original = Value::Object(fields.clone());
        fields.remove("ExpressionAttributeNames");
        return Some(original);
    }
    None
}

/// `error`, or the refusal of the deserializer for `original` (the body
/// [`defer_empty_names_map`] returned) when a map was dropped.
pub(crate) fn refusal_ahead_of<T: DeserializeOwned>(
    original: Option<&Value>,
    error: DynamoDbError,
) -> DynamoDbError {
    match original.map(|body| serde_json::from_value::<T>(body.clone())) {
        Some(Err(refusal)) => crate::deserialize_error(refusal),
        _ => error,
    }
}

#[cfg(test)]
mod handler_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const EMPTY: &str = "Empty attribute name";
    const TOO_LARGE: &str = "Attribute name is too large, must be less than 65536 bytes";

    fn answer(names: &[&str]) -> Option<String> {
        match check_names(names.iter().copied(), &LimitsConfig::default()) {
            Ok(()) => None,
            Err(DynamoDbError::ValidationException(msg)) => Some(msg),
            Err(other) => panic!("unexpected error: {other:?}"),
        }
    }

    fn duplicate(name: &str) -> String {
        format!(
            "One or more parameter values were invalid: Duplicate value in attribute name: {name}"
        )
    }

    #[test]
    fn repeated_attribute_name_is_refused_with_the_name() {
        assert_eq!(answer(&["a", "a"]), Some(duplicate("a")));
    }

    #[test]
    fn repeated_attribute_name_reports_the_name_whose_second_copy_comes_first() {
        assert_eq!(answer(&["a", "b", "b", "a"]), Some(duplicate("b")));
        assert_eq!(answer(&["b", "b", "a", "a"]), Some(duplicate("b")));
        assert_eq!(answer(&["a", "a", "b", "b"]), Some(duplicate("a")));
        assert_eq!(answer(&["a", "b", "a", "b"]), Some(duplicate("a")));
    }

    #[test]
    fn distinct_attribute_names_are_accepted() {
        assert_eq!(answer(&[]), None);
        assert_eq!(answer(&["a"]), None);
        assert_eq!(answer(&["a", "b", "A", "a "]), None);
        let largest = "m".repeat(65_535);
        assert_eq!(answer(&[largest.as_str(), "a"]), None);
    }

    #[test]
    fn the_first_bad_element_in_list_order_is_reported() {
        let large = "m".repeat(65_536);
        let large = large.as_str();
        assert_eq!(answer(&["", ""]).as_deref(), Some(EMPTY));
        assert_eq!(answer(&["", "a", "a"]).as_deref(), Some(EMPTY));
        assert_eq!(answer(&["a", "", "a"]).as_deref(), Some(EMPTY));
        assert_eq!(answer(&["a", "a", ""]), Some(duplicate("a")));
        assert_eq!(answer(&[large, large]).as_deref(), Some(TOO_LARGE));
        assert_eq!(answer(&[large, "a", "a"]).as_deref(), Some(TOO_LARGE));
        assert_eq!(answer(&["a", "a", large]), Some(duplicate("a")));
        // A list of one bad name gets the same walk.
        assert_eq!(answer(&[""]).as_deref(), Some(EMPTY));
        assert_eq!(answer(&[large]).as_deref(), Some(TOO_LARGE));
    }

    #[test]
    fn the_size_is_counted_in_utf8_bytes_against_the_configured_limit() {
        let two_byte = "\u{e9}".repeat(32_768);
        assert_eq!(answer(&[two_byte.as_str()]).as_deref(), Some(TOO_LARGE));
        let limits = LimitsConfig {
            max_attribute_name_bytes: 10,
            ..LimitsConfig::default()
        };
        assert!(check_names(["a".repeat(10).as_str()].into_iter(), &limits).is_ok());
        let Err(DynamoDbError::ValidationException(msg)) =
            check_names(["a".repeat(11).as_str()].into_iter(), &limits)
        else {
            panic!("an 11 byte name is over a limit of 10");
        };
        assert_eq!(
            msg,
            "Attribute name is too large, must be less than 11 bytes"
        );
    }

    #[test]
    fn an_empty_names_map_is_dropped_only_beside_a_bad_list() {
        let limits = LimitsConfig::default();
        let defer = |mut body: Value| {
            let bad_list = check_raw(&body, &limits).is_err();
            defer_empty_names_map(&mut body, bad_list);
            body
        };
        let dropped = defer(json!({"ExpressionAttributeNames": {}, "AttributesToGet": ["a", "a"]}));
        assert_eq!(dropped, json!({"AttributesToGet": ["a", "a"]}));
        let dropped = defer(json!({"ExpressionAttributeNames": {}, "AttributesToGet": [""]}));
        assert_eq!(dropped, json!({"AttributesToGet": [""]}));
        for kept in [
            json!({"ExpressionAttributeNames": {}, "AttributesToGet": ["a", "b"]}),
            json!({"ExpressionAttributeNames": {}}),
            json!({"ExpressionAttributeNames": {"#x": "x"}, "AttributesToGet": ["a", "a"]}),
            json!({"ExpressionAttributeNames": {}, "AttributesToGet": ["a", 1, "a"]}),
            json!({"ExpressionAttributeValues": {}, "AttributesToGet": ["a", "a"]}),
        ] {
            assert_eq!(defer(kept.clone()), kept);
        }
    }

    #[test]
    fn the_map_that_was_dropped_comes_back_as_the_original_body() {
        let mut body = json!({"ExpressionAttributeNames": {}, "AttributesToGet": ["a", "a"]});
        let original = defer_empty_names_map(&mut body, true);
        assert_eq!(
            original,
            Some(json!({"ExpressionAttributeNames": {}, "AttributesToGet": ["a", "a"]}))
        );
        let mut good = json!({"ExpressionAttributeNames": {}, "AttributesToGet": ["a", "b"]});
        assert_eq!(defer_empty_names_map(&mut good, false), None);
    }

    #[test]
    fn an_earlier_refusal_gives_way_to_the_empty_map_only_when_one_was_dropped() {
        let other = || DynamoDbError::ValidationException("other".to_owned());
        let original = json!({"TableName": "t", "Key": {"pk": {"S": "x"}},
                               "ExpressionAttributeNames": {}});
        let text = |error: DynamoDbError| error.message().to_owned();
        assert_eq!(
            text(refusal_ahead_of::<extenddb_core::types::GetItemInput>(
                Some(&original),
                other()
            )),
            "ExpressionAttributeNames must not be empty"
        );
        assert_eq!(
            text(refusal_ahead_of::<extenddb_core::types::GetItemInput>(
                None,
                other()
            )),
            "other"
        );
    }

    #[test]
    fn a_list_whose_placeholder_text_is_over_the_expression_limit_is_not_walked() {
        // `#_ag0` is 5 bytes. Each of `#_ag1` to `#_ag9` is 5 bytes and a
        // `, ` before it: 10 names take 5 + 9 * 7 = 68 bytes.
        assert_eq!(placeholder_text_len(1, 4096), 5);
        assert_eq!(placeholder_text_len(10, 4096), 68);
        let limits = LimitsConfig {
            max_expression_length_bytes: 68,
            ..LimitsConfig::default()
        };
        let repeat = |count: usize| {
            let mut names: Vec<String> = (0..count).map(|i| format!("n{i}")).collect();
            names.push("n0".to_owned());
            names
        };
        // 10 names fit the limit: the walk refuses the repeat.
        let fits = repeat(9);
        assert!(check_names(fits.iter().map(String::as_str), &limits).is_err());
        // 11 names do not: the expression size check answers, as it did.
        let over = repeat(10);
        assert!(check_names(over.iter().map(String::as_str), &limits).is_ok());
        // The same holds for the default limit and 5001 names.
        let long = repeat(5000);
        assert!(check_names(long.iter().map(String::as_str), &LimitsConfig::default()).is_ok());
    }

    #[test]
    fn a_raw_body_with_a_non_string_element_is_left_to_the_deserializer() {
        let limits = LimitsConfig::default();
        assert!(check_raw(&json!({"AttributesToGet": ["a", 1, "a"]}), &limits).is_ok());
        assert!(check_raw(&json!({"AttributesToGet": ["", null]}), &limits).is_ok());
        assert!(check_raw(&json!({"AttributesToGet": "a"}), &limits).is_ok());
        assert!(check_raw(&json!({}), &limits).is_ok());
        assert!(check_raw(&json!({"AttributesToGet": ["a", "a"]}), &limits).is_err());
    }
}
