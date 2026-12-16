// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `FilterExpression` or `ConditionExpression` sent as the empty string.
//!
//! Amazon `DynamoDB` refuses one with `Invalid FilterExpression: The
//! expression can not be empty;` (or `ConditionExpression`) on `Query`,
//! `Scan`, `PutItem`, `UpdateItem`, `DeleteItem` and the `Put`, `Update` and
//! `Delete` actions of `TransactWriteItems`, on a table that exists and on
//! one that does not (measured 2026-12-09, each request twice). The empty
//! member counts as an expression parameter in the expression and
//! non-expression parameter mix check. The refusal comes after the checks on
//! the request's members (the enums the service reads first, `Limit`,
//! `TotalSegments`, that mix, the attribute names and values) and ahead of
//! `Select`, the other expressions, the unused name and value checks, the
//! key checks and the table lookup. Inside a transaction an action's empty
//! condition comes ahead of its update expression and of a later action's
//! faults.

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionKind;

/// Refuse `expr` when it is the empty string, with the service's text for
/// `kind`. An absent member and any other text pass.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` for an empty expression.
pub fn refuse_empty_expression(
    expr: Option<&str>,
    kind: ExpressionKind,
) -> Result<(), DynamoDbError> {
    if expr == Some("") {
        return Err(DynamoDbError::ValidationException(format!(
            "Invalid {kind}: The expression can not be empty;"
        )));
    }
    Ok(())
}

/// Leave the `Select` of a `Scan` body out when its `FilterExpression` is
/// empty, or when `bad_name` says its `AttributesToGet` holds a name the
/// request is refused for, so that refusal is reported ahead of an invalid
/// `Select`, as the service does. For an empty filter (measured 2026-12-09)
/// `Select: "BOGUS"` beside the filter answers the empty filter, and beside an
/// invalid `ReturnConsumedCapacity` only `ReturnConsumedCapacity`. For a bad
/// name (Dec 2026) `Select: "bad"` answers the name. With both enums invalid
/// beside a bad name the request answers the one `ReturnConsumedCapacity`
/// error (us-east-1, 2026-12-11 and 2026-12-12), which the caller's enum
/// check gives once `Select` is gone. `Query` checks `Select` after its
/// expressions, so it needs no deferral. The refusal is made before any check
/// that reads `Select`, so the request answers the same either way.
///
/// The body keeps `Select` when it is not a string, which the deserializer
/// reports as a shape fault ahead of every check. It also keeps `Select` when
/// an `ExpressionAttributeValues` entry is one the service cannot read as one
/// type, whatever the reason `Select` would wait: such a body reports an
/// invalid `Select` ahead of the empty filter (measured 2026-12-09) and ahead
/// of a bad name (us-east-1, 2026-12-13, with no filter, an empty filter and
/// `x = :v`, and for `[""]` with no filter).
pub fn defer_select(body: &mut Value, bad_name: bool) {
    if select_waits(body, bad_name)
        && let Some(fields) = body.as_object_mut()
    {
        fields.remove("Select");
    }
}

/// `checked`, the `Query` check of the `KeyConditions` and `QueryFilter`
/// value numbers, with its failure replaced by the empty filter's refusal
/// when the body's `FilterExpression` is empty: the service reports the
/// empty filter ahead of those numbers (measured 2026-12-10, a `KeyConditions`
/// value `{"N": "abc"}` beside an empty filter, on a table that exists and on
/// one that does not). The check runs ahead of the IAM decision, so the
/// refusal stays a `ValidationException` there.
///
/// # Errors
///
/// Returns the check's error, or the empty filter's in its place.
pub fn filter_ahead_of(
    body: &Value,
    checked: Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    if checked.is_err() {
        refuse_empty_expression(
            body.get("FilterExpression").and_then(Value::as_str),
            ExpressionKind::Filter,
        )?;
    }
    checked
}

fn select_waits(body: &Value, bad_name: bool) -> bool {
    body.get("Select").is_some_and(Value::is_string)
        && (bad_name || body.get("FilterExpression").and_then(Value::as_str) == Some(""))
        && !body
            .get("ExpressionAttributeValues")
            .and_then(Value::as_object)
            .is_some_and(|values| {
                values
                    .values()
                    .any(crate::query_key_values::unreadable::unreadable)
            })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn only_the_empty_string_is_refused() {
        let refused = refuse_empty_expression(Some(""), ExpressionKind::Filter).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "Invalid FilterExpression: The expression can not be empty;"
        );
        assert!(refuse_empty_expression(None, ExpressionKind::Condition).is_ok());
        assert!(refuse_empty_expression(Some(" "), ExpressionKind::Condition).is_ok());
        assert!(refuse_empty_expression(Some("a = :v"), ExpressionKind::Condition).is_ok());
    }

    #[test]
    fn select_waits_for_a_bad_name_when_the_caller_says_so() {
        let deferred = |mut body: Value, bad_name: bool| {
            defer_select(&mut body, bad_name);
            body.get("Select").cloned()
        };
        assert_eq!(deferred(json!({"Select": "bad"}), true), None);
        assert!(deferred(json!({"Select": "bad"}), false).is_some());
        assert!(deferred(json!({"Select": 5}), true).is_some());
        // An unreadable value keeps `Select`, whether a bad name or an empty
        // filter makes it wait.
        let unreadable = json!({"Select": "bad", "ExpressionAttributeValues": {":x": {"X": "1"}}});
        assert!(deferred(unreadable, true).is_some());
        let two_types = json!({"Select": "bad",
                               "ExpressionAttributeValues": {":v": {"S": "x", "N": "1"}}});
        assert!(deferred(two_types, true).is_some());
    }

    #[test]
    fn select_waits_only_for_an_empty_filter() {
        let deferred = |mut body: Value| {
            defer_select(&mut body, false);
            body.get("Select").cloned()
        };
        assert_eq!(
            deferred(json!({"FilterExpression": "", "Select": "BOGUS"})),
            None
        );
        for kept in [
            json!({"FilterExpression": " ", "Select": "BOGUS"}),
            json!({"FilterExpression": "a = :v", "Select": "BOGUS"}),
            json!({"Select": "BOGUS"}),
            json!({"FilterExpression": "", "Select": 5}),
            json!({"FilterExpression": "", "Select": "BOGUS",
                   "ExpressionAttributeValues": {":x": {"X": "1"}}}),
        ] {
            assert!(deferred(kept.clone()).is_some(), "{kept}");
        }
    }
}
