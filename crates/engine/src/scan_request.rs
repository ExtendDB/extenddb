// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Scan` checks that run on the request body alone, before the body is
//! deserialized and before the table is looked up.
//!
//! Measured 2026-10-25, 2026-11-19 and 2026-11-23 (us-east-1, each request
//! twice), for a body whose `ExpressionAttributeValues` the service can read,
//! the service answers in this order:
//!
//! 1. the range constraints on `Limit` (at least 1), `Segment` (0 to 999999)
//!    and `TotalSegments` (1 to 1000000), each checked when present, whether or
//!    not the other segment field is. This module reports the first fault in
//!    the order `Limit`, `Segment`, `TotalSegments`, with the `Limit` text
//!    `Query` uses and the `Segment` and `TotalSegments` texts of the previous
//!    release. The service reports every range fault in one message, and its
//!    texts differ from these for `Segment` and `TotalSegments`, and for a
//!    `Limit` outside the int32 range. The length of the table name of a
//!    table ARN in `TableName` comes next (see `validate_table_arn`);
//! 2. the `ReturnConsumedCapacity` enum;
//! 3. the expression and non-expression parameter mix;
//! 4. the `ExpressionAttributeNames` checks (see `validate_names`);
//! 5. every number in `ExpressionAttributeValues`, `NS` members and values
//!    nested in `L` and `M` included, whether a `FilterExpression` reads the
//!    value, nothing reads it, or the request carries no expression at all; a
//!    Unicode decimal digit counts as the digit it stands for;
//! 6. an empty set and a set with a duplicate member (see `validate_sets`);
//! 7. the `Select` enum. Beside a `ConditionalOperator`, the size of the
//!    values, an unused names or values map and the operator's usage and
//!    value come first (see `conditional_operator_checks`). Both enums
//!    invalid answers the `ReturnConsumedCapacity` error alone. Beside an empty
//!    `FilterExpression` this check is left out: the handler refuses the
//!    empty filter ahead of `Select` (see `defer_select_to_empty_filter`).
//!
//! A body whose `ExpressionAttributeValues` holds a value the service cannot
//! read as one type (a null, no type descriptor, an unknown one, more than
//! one, a null payload) takes another order on the service. An invalid
//! `Select` and `ReturnConsumedCapacity` are reported together, with the
//! range faults, then the table ARN, the mix, the names and the values.
//! Here `unreadable_value_checks` takes the request ahead of the range
//! checks above and reports the range faults in the counted form.
//!
//! On the service the undefined placeholder, unused value and filter syntax
//! checks also come ahead of the `Select` enum and the table lookup (measured
//! 2026-11-19 and 2026-11-23: `{"Select": "bad", "FilterExpression": "a =
//! :undef"}` answers the undefined placeholder text). Here those checks stay
//! in the handler, after the `Select` enum, beside the `Segment` pairing,
//! `IndexName`, `ConsistentRead`, `Select` with `ProjectionExpression` and
//! `ExclusiveStartKey` checks.
//!
//! A member of the wrong JSON type is reported ahead of all of these, as a
//! `SerializationException`; see `shape_fault_first`.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, ScanInput};
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::query_key_values::{
    LIMIT_BELOW_ONE, RETURN_CONSUMED_CAPACITY, SELECT, non_empty, present,
    readable_for_shape_check, shape_fault_first, sorted_entries, unreadable,
    unreadable_value_checks, validate_expression_attribute_value_numbers, validate_names,
};

/// The `Scan` checks that run on the raw request body, in the order the
/// module documentation gives.
///
/// The checks read the raw body, so a field that does not deserialize (an
/// invalid `Select`, for one) does not stop the ones before it. When a check
/// fails, each member of the body is deserialized on its own as part of a
/// [`ScanInput`], and a `SerializationException` from that is the answer
/// instead, as the service reports a shape fault ahead of every validation;
/// see `shape_fault_first`. For that read the parts of an
/// `ExpressionAttributeValues` value that the service cannot read are
/// replaced (see `readable_for_shape_check`), so a null value is not a shape
/// fault. A body that passes every check is not deserialized here.
///
/// The server runs the same function ahead of the IAM decision.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text, or
/// `DynamoDbError::SerializationException` for a body of the wrong shape.
pub fn validate_scan_request_body(
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    scan_request_checks(body, limits)
        .map_err(|check| shape_fault_first::<ScanInput>(&readable_for_shape_check(body), check))
}

/// The `Scan` checks in the service's order; see
/// [`validate_scan_request_body`].
fn scan_request_checks(body: &Value, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    let values = body
        .get("ExpressionAttributeValues")
        .and_then(Value::as_object);
    if let Some(values) = values
        && values.values().any(unreadable)
    {
        return unreadable_value_checks(body, values, validate_table_arn_and_parameter_mix, true);
    }

    validate_ranges(body)?;

    validate_table_arn(body)?;
    crate::validate_enum_fields(
        body,
        &[crate::EnumField {
            json_name: "ReturnConsumedCapacity",
            valid: RETURN_CONSUMED_CAPACITY,
            clause: crate::EnumClause::Named("returnConsumedCapacity"),
        }],
    )?;

    validate_parameter_mix(body)?;
    validate_names(body)?;

    if let Some(values) = values {
        validate_expression_attribute_value_numbers(values)?;
        validate_sets(values)?;
    }

    // An empty FilterExpression is reported ahead of `Select`, after the
    // values size check of `handle_scan`; see `defer_select_to_empty_filter`.
    if crate::expression_helpers::empty::select_waits_for_empty_filter(body) {
        return Ok(());
    }
    // So are the checks of a ConditionalOperator; see
    // `conditional_operator_checks`. Beside an invalid `Select` they run
    // here, so the server answers them ahead of the IAM decision, as it
    // answers an invalid `Select` alone.
    if present(body, "ConditionalOperator") {
        let select = validate_select(body);
        if select.is_err() && !read_stops_ahead_of_operator(body) {
            crate::conditional_operator::conditional_operator_checks(body, "ScanFilter", limits)?;
        }
        return select;
    }
    validate_select(body)
}

/// Whether the read of `body` without its `Select` and `ConditionalOperator`
/// stops at a fault the service reports beside the enums, ahead of the
/// operator's usage: a null or missing member or a value the read refuses
/// that is not a set fault, such as an empty `AttributeValue` (measured
/// 2026-12-24 and 2026-12-31, us-east-1, each request twice: `XOR` with one
/// filter entry holding such a value beside `"Select": "BOGUS"` lists the
/// `select` and `conditionalOperator` clauses, and `AND` with no filter and
/// an empty value in `ExclusiveStartKey` answers the `select` clause). A
/// member of the wrong JSON type is left to `shape_fault_first`. Any member
/// can hold such a value, so the whole body is read; this runs only on a
/// body the service refuses.
fn read_stops_ahead_of_operator(body: &Value) -> bool {
    let mut rest = body.clone();
    if let Some(fields) = rest.as_object_mut() {
        fields.shift_remove("Select");
        fields.shift_remove("ConditionalOperator");
    }
    crate::read_body::<ScanInput>(rest)
        .map_err(crate::deserialize_error)
        .is_err_and(|fault| !crate::conditional_operator::is_set_fault(&fault))
}

/// The `Select` enum check.
fn validate_select(body: &Value) -> Result<(), DynamoDbError> {
    crate::validate_enum_fields(
        body,
        &[crate::EnumField {
            json_name: "Select",
            valid: SELECT,
            clause: crate::EnumClause::Named("select"),
        }],
    )
}

/// The length of the table name of a table ARN in `TableName`. The service
/// checks it after the ranges and ahead of the other checks, and beside a
/// value it cannot read, after the enums and ahead of the parameter mix
/// (measured 2026-12-18, each request twice, with the table name `ab`: the
/// ARN text answers beside an invalid `Select`, a mix, an empty names map,
/// `{"N": "bob"}`, a duplicate `NS`, `{"X": "1"}` and an empty filter;
/// `Limit: 0` answers ahead of it; an invalid `Select` and
/// `ReturnConsumedCapacity` beside `{}` answer both enum clauses alone).
fn validate_table_arn(body: &Value) -> Result<(), DynamoDbError> {
    match body.get("TableName").and_then(Value::as_str) {
        Some(name) => extenddb_core::validation::table_name_length::validate_table_arn_length(name),
        None => Ok(()),
    }
}

/// The checks `unreadable_value_checks` makes after the enums: the table ARN,
/// then the parameter mix.
fn validate_table_arn_and_parameter_mix(body: &Value) -> Result<(), DynamoDbError> {
    validate_table_arn(body)?;
    validate_parameter_mix(body)
}

/// The expression and non-expression parameter mix check.
fn validate_parameter_mix(body: &Value) -> Result<(), DynamoDbError> {
    extenddb_core::validation::validate_no_expression_param_mixing(
        &[
            ("AttributesToGet", non_empty(body, "AttributesToGet")),
            ("ScanFilter", non_empty(body, "ScanFilter")),
            ("ConditionalOperator", present(body, "ConditionalOperator")),
        ],
        &[
            (
                "ProjectionExpression",
                present(body, "ProjectionExpression"),
            ),
            ("FilterExpression", present(body, "FilterExpression")),
        ],
    )
}

/// The faults the `AttributeValue` deserializer reports as a
/// `ValidationException`, such as an empty set and a set with a duplicate
/// member, with the deserializer's text. The values are visited in
/// placeholder order. The service reports these after the
/// `ExpressionAttributeNames` checks and ahead of the `Select` enum (measured
/// 2026-11-19 and 2026-11-23: a duplicate or an empty `NS`, a duplicate `SS`
/// or `BS`, and a duplicate `NS` in an `L` beside `Select: "NOPE"` answer the
/// set text). Beside a number fault in another value, the service named
/// either value between two identical requests (measured 2026-11-19), and
/// this check comes after the numbers. A value of the wrong JSON type is left
/// to the shape fault check.
fn validate_sets(values: &Map<String, Value>) -> Result<(), DynamoDbError> {
    match sorted_entries(values).into_iter().find_map(|(_, value)| {
        match AttributeValue::deserialize(value).map_err(crate::deserialize_error) {
            Err(fault @ DynamoDbError::ValidationException(_)) => Some(fault),
            _ => None,
        }
    }) {
        Some(fault) => Err(fault),
        None => Ok(()),
    }
}

/// The range constraints on `Limit`, `Segment` and `TotalSegments`, the first
/// fault in that order. `Limit` answers [`LIMIT_BELOW_ONE`], the text `Query`
/// uses. `Segment` and `TotalSegments` keep the texts of the previous release.
fn validate_ranges(body: &Value) -> Result<(), DynamoDbError> {
    let get = |field: &str| body.get(field).and_then(Value::as_i64);
    if let Some(limit) = get("Limit")
        && limit < 1
    {
        return Err(DynamoDbError::ValidationException(
            LIMIT_BELOW_ONE.to_owned(),
        ));
    }
    if let Some(segment) = get("Segment") {
        if segment < 0 {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{segment}' at 'segment' failed to satisfy constraint: Member must have value greater than or equal to 0"
            )));
        }
        if segment > 999_999 {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{segment}' at 'segment' failed to satisfy constraint: Member must have value less than or equal to 999999"
            )));
        }
    }
    if let Some(total) = get("TotalSegments") {
        if total < 1 {
            return Err(DynamoDbError::ValidationException(
                "The parameter TotalSegments should be greater than or equal to 1".to_owned(),
            ));
        }
        if total > 1_000_000 {
            return Err(DynamoDbError::ValidationException(format!(
                "1 validation error detected: Value '{total}' at 'totalSegments' failed to satisfy constraint: Member must have value less than or equal to 1000000"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod counted_tests;
