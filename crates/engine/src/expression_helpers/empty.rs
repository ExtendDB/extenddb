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
use extenddb_core::types::UpdateItemInput;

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

/// Refuse the empty `ConditionExpression` of an `UpdateItem`, with the
/// `1 validation error detected: ` prefix of its expression errors, ahead of
/// the usage check and the `UpdateExpression`. The values' numbers come
/// first: an empty condition beside `{"N": "abc"}` answers the number
/// (measured 2026-12-09); the handler reads them later otherwise. `PutItem`
/// and `DeleteItem` read their numbers first and leave the refusal to
/// `resolve_condition`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn refuse_empty_update_condition(input: &UpdateItemInput) -> Result<(), DynamoDbError> {
    if input.condition_expression.as_deref() == Some("") {
        extenddb_core::validation::number::operations::update_item_values(input)?;
    }
    refuse_empty_expression(
        input.condition_expression.as_deref(),
        ExpressionKind::Condition,
    )
    .map_err(super::single_item_write_prefix)
}

/// Leave the `Select` of a `Query` or `Scan` body out when its
/// `FilterExpression` is empty, so the empty filter is reported ahead of an
/// invalid `Select`, as the service does (measured 2026-12-09: `Select:
/// "BOGUS"` beside an empty filter answers the empty filter on both
/// operations, and beside an invalid `ReturnConsumedCapacity` on `Scan` only
/// `ReturnConsumedCapacity`). The empty filter is refused before any check
/// that reads `Select`, so the request answers the same either way.
///
/// The body keeps `Select` when it is not a string, which the deserializer
/// reports as a shape fault ahead of every check, and when an
/// `ExpressionAttributeValues` entry is one the service cannot read as one
/// type: such a body reports an invalid `Select` ahead of the filter
/// (measured 2026-12-09 on both operations).
pub fn defer_select_to_empty_filter(body: &mut Value) {
    if select_waits_for_empty_filter(body)
        && let Some(fields) = body.as_object_mut()
    {
        fields.remove("Select");
    }
}

/// Run a `Query` body's pre-deserialization `checks`, which the server runs
/// ahead of the IAM decision and the handler after it, each failure replaced
/// by the shape fault the body holds, if any (see
/// `query_key_values::shape_fault_first`). They run on the body as sent
/// first; when they pass, the handler refuses an empty filter after
/// the IAM decision, as before. When they fail and the body's `Select`
/// waits for an empty filter (see [`defer_select_to_empty_filter`]), they
/// run again without it: a fault they still find is the answer; else the
/// body is read as `T` and the empty filter is refused here, ahead of the
/// `Select` refusal the service reports after it. So a request that failed
/// these checks still fails them, with the empty filter where the service
/// puts it, and one that passed them still passes.
///
/// # Errors
///
/// Returns the checks' error, the deserializer's, or the empty filter's.
pub fn with_deferred_select<T: serde::de::DeserializeOwned>(
    body: &Value,
    checks: impl Fn(&Value) -> Result<(), DynamoDbError>,
) -> Result<(), DynamoDbError> {
    let checked = |body: &Value| {
        checks(body).map_err(|check| {
            let readable = crate::query_key_values::unreadable::readable_for_shape_check(body);
            crate::query_key_values::shape_fault_first::<T>(&readable, check)
        })
    };
    let refused = checked(body);
    if refused.is_ok() || !select_waits_for_empty_filter(body) {
        return refused;
    }
    let mut deferred = body.clone();
    defer_select_to_empty_filter(&mut deferred);
    checked(&deferred)?;
    serde_json::from_value::<T>(deferred).map_err(crate::deserialize_error)?;
    refuse_empty_expression(Some(""), ExpressionKind::Filter)
}

fn select_waits_for_empty_filter(body: &Value) -> bool {
    body.get("FilterExpression").and_then(Value::as_str) == Some("")
        && body.get("Select").is_some_and(Value::is_string)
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
    fn the_deferred_checks_answer_the_empty_filter_only_for_a_refused_select() {
        // A stand-in for the Select check: refuses any Select but COUNT.
        let select_check = |body: &Value| match body.get("Select").and_then(Value::as_str) {
            Some("COUNT") | None => Ok(()),
            Some(_) => Err(DynamoDbError::ValidationException("select".to_owned())),
        };
        let answer = |body: Value| {
            with_deferred_select::<Value>(&body, select_check).map_err(|e| e.to_string())
        };
        assert_eq!(
            answer(json!({"FilterExpression": "", "Select": "BOGUS"})),
            Err("Invalid FilterExpression: The expression can not be empty;".to_owned())
        );
        assert_eq!(
            answer(json!({"FilterExpression": "", "Select": "COUNT"})),
            Ok(())
        );
        assert_eq!(
            answer(json!({"FilterExpression": "a = :v", "Select": "BOGUS"})),
            Err("select".to_owned())
        );
        let first = |_: &Value| Err(DynamoDbError::ValidationException("first".to_owned()));
        let body = json!({"FilterExpression": "", "Select": "BOGUS"});
        assert_eq!(
            with_deferred_select::<Value>(&body, first)
                .unwrap_err()
                .to_string(),
            "first"
        );
    }

    #[test]
    fn select_waits_only_for_an_empty_filter() {
        let deferred = |mut body: Value| {
            defer_select_to_empty_filter(&mut body);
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
            let refused = |_: &Value| Err(DynamoDbError::ValidationException("kept".to_owned()));
            assert_eq!(
                with_deferred_select::<Value>(&kept, refused)
                    .unwrap_err()
                    .to_string(),
                "kept"
            );
        }
    }
}
