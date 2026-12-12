// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `AttributesToGet` name checks of `GetItem`, `BatchGetItem`, `Query`
//! and `Scan`.
//!
//! The service walks the list once, in list order, and refuses the first bad
//! element: an empty name, a name of more than 65535 bytes (ExtendDB reads
//! the limit from `max_attribute_name_bytes` of `[limits]`), or a name that
//! came earlier in the list
//! (measured in Dec 2026: `["", ""]`, `["", "a", "a"]` and `["a", "", "a"]`
//! answer the empty text, `[<65536 bytes>, "a", "a"]` the size text, and
//! `["a", "a", ""]` the duplicate text, on all four operations). The same
//! walk refuses a list of one empty or oversized name, which `GetItem` answers
//! with the same texts (measured 2026-12-10, issue #1928).
//!
//! The walk covers the whole list, also a list of 468 names or more, whose
//! `#_ag<i>` placeholder text is over 4096 bytes (DynamoDB answered the
//! duplicate at 468, 2001 and 5001 names). Its place among the other checks
//! was measured in us-east-1 on 2026-12-11 and 2026-12-12: ahead of the
//! parameter mix, the usage checks of `ExpressionAttributeNames` and
//! `ExpressionAttributeValues`, an empty `ExpressionAttributeNames` map and a
//! key listed twice in the same `BatchGetItem` table, and behind
//! `ReturnConsumedCapacity`, `Limit` 0, `TotalSegments` 0 and the `GetItem`
//! key number check, also beside an empty map.

use std::collections::HashSet;

use serde_json::{Map, Value};

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::validation::{AttributeNameRequestForm, check_attribute_name_size};

/// Refuse the first bad name in an `AttributesToGet` list.
///
/// Names are compared as exact strings. For a repeated name, the name in the
/// text is the one whose second copy comes first in the list.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text for
/// the first empty, oversized or repeated name.
pub(crate) fn check_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let mut seen = HashSet::new();
    for name in names {
        if name.is_empty() {
            return Err(DynamoDbError::ValidationException(
                "Empty attribute name".to_owned(),
            ));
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
    check_names(names, limits)
}

/// Drop an empty `ExpressionAttributeNames` map from `request` when
/// `bad_list` says its `AttributesToGet` holds a bad name (the caller's
/// [`check_raw`] failed).
///
/// The deserializer refuses an empty map (`ExpressionAttributeNames must not
/// be empty`) before a handler runs, but the service answers the bad name
/// first on `GetItem` and `Scan` (measured in Dec 2026). The handler's name
/// check runs on the same list and refuses the request, so dropping the map
/// never lets it through. Beside a good list the map stays and keeps its
/// refusal.
pub(crate) fn defer_empty_names_map(request: &mut Value, bad_list: bool) {
    let empty_map = request
        .get("ExpressionAttributeNames")
        .and_then(Value::as_object)
        .is_some_and(Map::is_empty);
    if empty_map
        && bad_list
        && let Some(fields) = request.as_object_mut()
    {
        fields.remove("ExpressionAttributeNames");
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
        assert!(check_names(["a".repeat(10).as_str()], &limits).is_ok());
        let Err(DynamoDbError::ValidationException(msg)) =
            check_names(["a".repeat(11).as_str()], &limits)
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
    fn a_raw_body_with_a_non_string_element_is_left_to_the_deserializer() {
        let limits = LimitsConfig::default();
        assert!(check_raw(&json!({"AttributesToGet": ["a", 1, "a"]}), &limits).is_ok());
        assert!(check_raw(&json!({"AttributesToGet": ["", null]}), &limits).is_ok());
        assert!(check_raw(&json!({"AttributesToGet": "a"}), &limits).is_ok());
        assert!(check_raw(&json!({}), &limits).is_ok());
        assert!(check_raw(&json!({"AttributesToGet": ["a", "a"]}), &limits).is_err());
    }
}
