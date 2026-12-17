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
//!
//! The name is also refused ahead of the IAM decision, for a table that
//! exists (us-east-1, 2026-12-13); see [`refuse_before_authorization`] and
//! `query_key_values::validate_query_request_body`.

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

/// Refuse a `GetItem`, `BatchGetItem` or `Scan` body for a bad
/// `AttributesToGet` name, ahead of the IAM decision. `Query` does the same
/// through [`crate::query_key_values::validate_query_request_body`].
///
/// DynamoDB answered the name to a caller whose resource policy denies the
/// operation, on a table that exists, for `["a","a"]` and `[""]` (us-east-1,
/// 2026-12-13). Its answer for a missing table, or for a caller that no
/// policy names, is not on record; they get the name too.
///
/// The name is the answer only when no check ahead of it in the handler
/// refuses the body (see `get_item::read_request`, `scan::read_request` and
/// `batch_get_item::read_request`). A body with an earlier fault, and a body
/// of another operation, return `Ok` here and keep the handler's answer
/// after the IAM decision.
///
/// # Errors
///
/// Returns the `ValidationException` of [`check_names`] for the first bad name.
pub fn refuse_before_authorization(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let has_bad_name = match operation {
        "GetItem" | "Scan" => check_raw(body, limits).is_err(),
        "BatchGetItem" => body
            .get("RequestItems")
            .and_then(Value::as_object)
            .is_some_and(|tables| tables.values().any(|t| check_raw(t, limits).is_err())),
        _ => false,
    };
    if !has_bad_name {
        return Ok(());
    }
    let body = body.clone();
    let names = match operation {
        "GetItem" => crate::get_item::read_request(body, limits).map(|(_, names)| names),
        "Scan" => crate::scan::read_request(body, limits).map(|(_, names)| names),
        _ => crate::batch_get_item::read_request(body, limits).map(|(_, names)| names),
    };
    names.unwrap_or(Ok(()))
}

/// Drop an empty `ExpressionAttributeNames` map from `request` when
/// `bad_list` says its `AttributesToGet` holds a bad name (the caller's
/// [`check_raw`] fails). `bad_list` runs only for a request with an empty map.
///
/// The deserializer refuses an empty map (`ExpressionAttributeNames must not
/// be empty`) before a handler runs, but the service answers the bad name
/// first on `GetItem` and `Scan` (measured in Dec 2026). The handler's name
/// check runs on the same list and refuses the request, so dropping the map
/// never lets it through. Beside a good list the map stays and keeps its
/// refusal.
pub(crate) fn defer_empty_names_map(request: &mut Value, bad_list: impl FnOnce(&Value) -> bool) {
    let empty_map = request
        .get("ExpressionAttributeNames")
        .and_then(Value::as_object)
        .is_some_and(Map::is_empty);
    if empty_map
        && bad_list(request)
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
            defer_empty_names_map(&mut body, |request| check_raw(request, &limits).is_err());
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

    #[test]
    fn a_bad_name_is_refused_ahead_of_authorization_on_the_three_handler_operations() {
        let limits = LimitsConfig::default();
        let key = json!({"pk": {"S": "x"}});
        let bodies = |names: Value| {
            [
                (
                    "GetItem",
                    json!({"TableName": "t", "Key": key, "AttributesToGet": names}),
                ),
                ("Scan", json!({"TableName": "t", "AttributesToGet": names})),
                (
                    "BatchGetItem",
                    json!({"RequestItems": {"t": {"Keys": [key], "AttributesToGet": names}}}),
                ),
            ]
        };
        for (names, want) in [
            (json!(["a", "a"]), duplicate("a")),
            (json!([""]), EMPTY.to_owned()),
        ] {
            for (operation, body) in bodies(names.clone()) {
                let got = refuse_before_authorization(operation, &body, &limits);
                assert!(
                    matches!(&got, Err(DynamoDbError::ValidationException(msg)) if *msg == want),
                    "{operation} {names}: {got:?}"
                );
            }
        }
        for (operation, body) in bodies(json!(["a", "b"])) {
            assert!(
                refuse_before_authorization(operation, &body, &limits).is_ok(),
                "{operation}"
            );
        }
        // Query goes through its own request checks, and other operations
        // carry no list.
        let query = json!({"TableName": "t", "AttributesToGet": ["a", "a"]});
        assert!(refuse_before_authorization("Query", &query, &limits).is_ok());
        assert!(refuse_before_authorization("PutItem", &query, &limits).is_ok());
    }

    #[test]
    fn a_fault_ahead_of_the_name_is_left_to_the_handler() {
        let limits = LimitsConfig::default();
        let names = json!(["a", "a"]);
        for (operation, body) in [
            (
                "GetItem",
                json!({"TableName": "t", "Key": {"pk": {"N": "bob"}}, "AttributesToGet": names}),
            ),
            (
                "Scan",
                json!({"TableName": "t", "Limit": 0, "AttributesToGet": names}),
            ),
            (
                "Scan",
                json!({"TableName": "t", "ReturnConsumedCapacity": "bad", "AttributesToGet": names}),
            ),
            (
                "BatchGetItem",
                json!({"RequestItems": {"t": {"Keys": [{"pk": {"S": "x"}}],
                    "AttributesToGet": names, "ProjectionExpression": "b"}}}),
            ),
            (
                "BatchGetItem",
                json!({"RequestItems": {"t": {"Keys": [],
                    "AttributesToGet": names}}}),
            ),
        ] {
            let got = refuse_before_authorization(operation, &body, &limits);
            assert!(got.is_ok(), "{operation} {body}: {got:?}");
        }
    }
}
