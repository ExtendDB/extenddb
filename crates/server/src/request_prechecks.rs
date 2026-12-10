// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Query` and `GetItem` checks the server makes before the IAM decision.
//!
//! The service checks a `Query` or `GetItem` body before the policy decision,
//! so every principal, one the policy denies included, gets the fault the
//! table owner gets (#1191). The server runs the checks the engine's handler
//! makes before it reads the table, for every principal, after the
//! cross-account refusal and before the IAM decision, and hands the checked
//! request to the engine, so each request is checked once. The checks read no
//! table, so their answer does not depend on whether the table exists, and a
//! check that needs the table, such as the key schema check of a key
//! condition, stays after authorization.
//!
//! A body with a string in `ConsistentRead` or `ScanIndexForward`, or a
//! `Limit` that is a number but not an integer, gets exactly the checks the
//! server made before the decision before this module, in the same order
//! (`validate_query_request_body`, then `refuse_duplicate_key_condition`, for
//! a Query; none for a GetItem), so every principal gets the same answer for
//! it as before. The handler checks the rest after the decision. The service
//! reads some of these members where ExtendDB's deserializer refuses them;
//! that divergence is older than this module and is not changed here.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::metrics::{LatencySegments, MetricsCollector};
use serde_json::Value;

/// A request whose checks that read no table passed.
pub(crate) enum PreChecked {
    Query(Box<extenddb_engine::CheckedQuery>),
    GetItem(extenddb_engine::CheckedGetItem),
}

/// What the checks of a request found: the checked request, if any, and
/// whether they refused it.
#[derive(Default)]
pub(crate) struct Precheck {
    pub(crate) checked: Option<PreChecked>,
    pub(crate) refused: bool,
}

/// Run [`check`] and record its outcome in `out`.
///
/// # Errors
///
/// The error of [`check`].
pub(crate) fn run(
    operation: &str,
    input: &Value,
    limits: &LimitsConfig,
    out: &mut Precheck,
) -> Result<(), DynamoDbError> {
    // A fault the server answered before the decision before this module is
    // recorded as it was then, as a request refused before dispatch; any
    // other is recorded as an engine error is.
    let checked = checked_marked(operation, input, limits).map_err(|(fault, earlier)| {
        out.refused = !earlier;
        fault
    })?;
    out.checked = checked;
    Ok(())
}

/// Check a `Query` or `GetItem` body before the IAM decision. `Ok(None)` for
/// another operation, or for a body the handler checks after the decision.
///
/// # Errors
///
/// The `ValidationException` or `SerializationException` of the first fault.
#[cfg(test)]
pub(crate) fn check(
    operation: &str,
    input: &Value,
    limits: &LimitsConfig,
) -> Result<Option<PreChecked>, DynamoDbError> {
    checked_marked(operation, input, limits).map_err(|(fault, _)| fault)
}

/// [`check`], with each fault marked `true` when the server made the check
/// that found it before the decision before this module. A refusal is
/// checked once to choose how it is recorded.
fn checked_marked(
    operation: &str,
    input: &Value,
    limits: &LimitsConfig,
) -> Result<Option<PreChecked>, (DynamoDbError, bool)> {
    match operation {
        "Query" if reads_a_coerced_member(operation, input) => {
            checked_before(input, limits).map_err(|fault| (fault, true))?;
            Ok(None)
        }
        "Query" => extenddb_engine::check_query_request_marked(
            input.clone(),
            &crate::leading_keys::names_map(input),
            limits,
        )
        .map(|checked| Some(PreChecked::Query(Box::new(checked)))),
        "GetItem" if reads_a_coerced_member(operation, input) => Ok(None),
        "GetItem" => extenddb_engine::check_get_item_request(input.clone(), limits)
            .map(|checked| Some(PreChecked::GetItem(checked)))
            .map_err(|fault| (fault, false)),
        _ => Ok(None),
    }
}

/// The checks the server made on a Query before the decision before this
/// module, in the same order.
fn checked_before(input: &Value, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    extenddb_engine::query_key_values::validate_query_request_body(input)?;
    extenddb_engine::refuse_duplicate_key_condition(
        input,
        &crate::leading_keys::names_map(input),
        limits,
    )
}

/// Run a checked request in the engine.
pub(crate) async fn dispatch(
    checked: PreChecked,
    ctx: &extenddb_engine::OperationContext,
) -> Result<extenddb_engine::DispatchResult, DynamoDbError> {
    match checked {
        PreChecked::Query(checked) => extenddb_engine::handle_checked_query(*checked, ctx).await,
        PreChecked::GetItem(checked) => {
            extenddb_engine::handle_checked_get_item(checked, ctx).await
        }
    }
}

/// Record a request the checks refused as an engine error is recorded: the
/// error, the request count and the latency segments, with the time up to the
/// refusal as the authorization segment. A refusal is a user error, which
/// carries no table.
#[allow(clippy::cast_precision_loss)]
pub(crate) fn record_refusal(
    metrics: &MetricsCollector,
    error: &DynamoDbError,
    account_id: &str,
    operation: &str,
    auth_us: f64,
    authz_start: std::time::Instant,
    handler_start: std::time::Instant,
) {
    crate::response::record_error_metrics(metrics, error, account_id, None, operation);
    metrics.record_request_count(account_id, operation);
    metrics.record_segments(
        account_id,
        operation,
        &LatencySegments {
            auth_us,
            authz_us: authz_start.elapsed().as_micros() as f64,
            throttle_us: 0.0,
            dispatch_us: 0.0,
            response_us: 0.0,
            total_us: handler_start.elapsed().as_micros() as f64,
        },
    );
}

/// Whether `input` has a member ExtendDB's deserializer refuses and the
/// service may read: a string in `ConsistentRead`, or in `ScanIndexForward` on
/// `Query`, and a number in `Limit` on `Query` that is not an integer.
fn reads_a_coerced_member(operation: &str, input: &Value) -> bool {
    let string = |member: &str| input.get(member).is_some_and(Value::is_string);
    string("ConsistentRead")
        || (operation == "Query"
            && (string("ScanIndexForward")
                || input
                    .get("Limit")
                    .is_some_and(|limit| limit.is_number() && limit.as_i64().is_none())))
}

#[cfg(test)]
mod tests {
    use super::{PreChecked, check};
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::{Value, json};

    fn checked(operation: &str, input: &Value) -> Result<Option<PreChecked>, DynamoDbError> {
        check(operation, input, &LimitsConfig::default())
    }

    #[test]
    fn a_query_fault_is_refused() {
        let input = json!({
            "TableName": "t",
            "KeyConditionExpression": "pk = :own AND sk = :missing",
            "ExpressionAttributeValues": {":own": {"S": "alice"}},
        });
        let got = checked("Query", &input);
        assert!(
            matches!(&got, Err(DynamoDbError::ValidationException(m)) if m.ends_with("attribute value: :missing")),
            "{:?}",
            got.err()
        );
    }

    #[test]
    fn a_get_item_fault_is_refused() {
        let input = json!({
            "TableName": "t",
            "Key": {"pk": {"S": "alice"}},
            "ProjectionExpression": "#n",
            "ExpressionAttributeNames": {"n": "a"},
        });
        let got = checked("GetItem", &input);
        assert!(
            matches!(&got, Err(DynamoDbError::ValidationException(m))
                if m == "ExpressionAttributeNames contains invalid key: Syntax error; key: \"n\""),
            "{:?}",
            got.err()
        );
    }

    #[test]
    fn a_body_without_a_fault_is_checked_once_here() {
        let query = json!({
            "TableName": "t",
            "KeyConditionExpression": "pk > :own",
            "ExpressionAttributeValues": {":own": {"S": "alice"}},
        });
        let get = json!({"TableName": "t", "Key": {"pk": {"S": "alice"}}});
        assert!(matches!(
            checked("Query", &query),
            Ok(Some(PreChecked::Query(_)))
        ));
        assert!(matches!(
            checked("GetItem", &get),
            Ok(Some(PreChecked::GetItem(_)))
        ));
    }

    /// The service reads these members; the handler checks the body after the
    /// decision. The `Query` checks the server made before the decision
    /// before this module still run.
    #[test]
    fn a_body_with_a_member_the_service_reads_is_left_to_the_handler() {
        let key = json!({"pk": {"S": "alice"}});
        let kce = "pk = :own";
        let own = json!({":own": {"S": "alice"}});
        let rows = [
            (
                "GetItem",
                json!({"TableName": "t", "Key": key, "ConsistentRead": "yes"}),
            ),
            (
                "GetItem",
                json!({"TableName": "t", "Key": key, "ConsistentRead": "yes",
                       "ProjectionExpression": "#n", "ExpressionAttributeNames": {"n": "a"}}),
            ),
            (
                "Query",
                json!({"TableName": "t", "KeyConditionExpression": kce,
                       "ExpressionAttributeValues": own, "ConsistentRead": "yes"}),
            ),
            (
                "Query",
                json!({"TableName": "t", "KeyConditionExpression": kce,
                       "ExpressionAttributeValues": own, "ScanIndexForward": "false"}),
            ),
            (
                "Query",
                json!({"TableName": "t", "KeyConditionExpression": kce,
                       "ExpressionAttributeValues": own, "Limit": 5.0}),
            ),
        ];
        for (operation, input) in rows {
            let got = checked(operation, &input);
            assert!(
                matches!(got, Ok(None)),
                "{operation} {input}: {:?}",
                got.err()
            );
        }
        let limit_zero = json!({"TableName": "t", "KeyConditionExpression": kce,
                                "ExpressionAttributeValues": own, "ConsistentRead": "yes",
                                "Limit": 0});
        assert!(matches!(
            checked("Query", &limit_zero),
            Err(DynamoDbError::ValidationException(_))
        ));
    }

    /// Beside such a member a Query gets the checks the server made before
    /// the decision before this module, with their answers: an invalid
    /// `Select` and two conditions on one key attribute go through
    /// `check_request` on the body as sent.
    #[test]
    fn a_body_with_a_member_the_service_reads_keeps_the_earlier_checks() {
        let own = json!({":own": {"S": "alice"}, ":b": {"S": "x"}});
        let select = json!({"TableName": "t", "KeyConditionExpression": "pk = :own",
                            "ExpressionAttributeValues": {":own": {"S": "alice"}},
                            "ConsistentRead": "yes", "Select": "BOGUS"});
        let got = checked("Query", &select).map(|_| ());
        assert!(
            matches!(&got, Err(DynamoDbError::ValidationException(m)) if m.contains("at 'select'")),
            "{got:?}"
        );
        let dup = json!({"TableName": "t", "KeyConditionExpression": "pk = :own AND pk = :b",
                         "ExpressionAttributeValues": own, "ConsistentRead": "yes"});
        assert!(matches!(
            checked("Query", &dup),
            Err(DynamoDbError::SerializationException(_))
        ));
        let names = json!({"TableName": "t", "KeyConditionExpression": "pk = :own",
                           "ExpressionAttributeValues": {":own": {"S": "alice"}},
                           "ExpressionAttributeNames": {"#k": 5}, "ConsistentRead": "yes"});
        assert!(matches!(checked("Query", &names), Ok(None)));
    }

    #[test]
    fn another_operation_is_not_checked_here() {
        let faulty = json!({"TableName": "t", "Limit": 0, "KeyConditionExpression": "pk = :a"});
        assert!(matches!(checked("Scan", &faulty), Ok(None)));
    }
}
