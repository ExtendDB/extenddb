// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `SearchVectors` request body and the checks that need no table.

use std::collections::HashMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, ReturnConsumedCapacity, read_request};
use extenddb_storage::StorageEngine;

use super::condition;

/// Maximum number of nearest neighbors a single search may request.
pub(super) const MAX_TOP_K: i64 = 100;
/// Maximum number of elements in a search vector.
pub(super) const MAX_SEARCH_VECTOR_LENGTH: usize = 4096;
/// `SearchVectors` request body.
///
/// The fields of the required members are declared in the order in which the
/// service names the first missing one: `IndexName`, `SearchVector`,
/// `TableName`, `TopK` (measured on 2026-12-07 in us-east-1). serde names the
/// first missing field in declaration order, so the order here is the answer.
#[derive(Debug, Clone, Deserialize)]
pub(super) struct SearchVectorsInput {
    #[serde(rename = "IndexName")]
    pub(super) index_name: String,
    #[serde(rename = "SearchVector")]
    pub(super) search_vector: Vec<AttributeValue>,
    #[serde(rename = "TableName")]
    pub(super) table_name: String,
    #[serde(rename = "TopK")]
    pub(super) top_k: i64,
    #[serde(rename = "SearchConditionExpression")]
    pub(super) search_condition_expression: Option<String>,
    #[serde(rename = "ProjectionExpression")]
    pub(super) projection_expression: Option<String>,
    #[serde(rename = "ExpressionAttributeNames")]
    pub(super) expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues")]
    pub(super) expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    pub(super) return_consumed_capacity: Option<String>,
}

/// Read the body. serde reads the members in key order (as written with
/// `serde_json/preserve_order`), so the first wrong-typed member answers, or
/// else the first missing member in declaration order. A missing member
/// answers only after every member was read without a type error.
/// `ReturnConsumedCapacity` is read as text and checked in [`check`], right
/// after the name checks. A `null` reads as a left-out member. The
/// review of #1842 measured the service answering the enum error after the
/// type errors, the `IndexName` length, a `SearchVector` of `[]` or over 4096
/// elements and a `TopK` below 1, and before a `TopK` above 100, the
/// `SearchVector` element types and the expression checks.
fn read(body: &Value) -> Result<SearchVectorsInput, serde_json::Error> {
    read_request(|| SearchVectorsInput::deserialize(body))
}

/// A `SearchVectors` request whose checks that need no table passed.
pub(super) struct Checked {
    pub(super) input: SearchVectorsInput,
    pub(super) query_vector: Vec<f32>,
    pub(super) parsed: condition::Parsed,
    pub(super) return_consumed_capacity: ReturnConsumedCapacity,
}

/// Check a `SearchVectors` request as far as the checks need no table.
/// `raw` is the request body as received, when the caller has it; see
/// [`read_error`].
///
/// # Errors
///
/// Returns the error of the first failed check.
pub(super) async fn check(
    body: &Value,
    raw: Option<&[u8]>,
    storage: &Arc<dyn StorageEngine>,
    account_id: &str,
    limits: &LimitsConfig,
    table_arn: &(dyn Fn(&str) -> Result<(), DynamoDbError> + Sync),
) -> Result<Checked, DynamoDbError> {
    let input = read(body).map_err(|e| read_error(e, raw))?;

    // Request-shape validation runs before the table lookup, so a malformed
    // request against a missing table reports the validation error rather than
    // ResourceNotFound. The request checks answer ahead of the backend's
    // vector search refusal.
    check_member_bounds(&input, limits)?;
    check_names(&input, limits, table_arn)?;

    crate::vector_gate::ensure_search_supported(storage.as_vector_search())?;

    // ReturnConsumedCapacity, after the name checks: the service answers its
    // enum error after those checks and before the ones below.
    let return_consumed_capacity = match input.return_consumed_capacity.as_deref() {
        None => ReturnConsumedCapacity::default(),
        Some(value) => ReturnConsumedCapacity::deserialize(Value::String(value.to_owned()))
            .map_err(|e| read_error(e, None))?,
    };

    // TopK upper bound, with the documented range message.
    if input.top_k > MAX_TOP_K {
        return Err(DynamoDbError::ValidationException(format!(
            "Provided TopK value '{}' is out of valid range. \
             The value must be between 1 and {MAX_TOP_K} inclusive",
            input.top_k
        )));
    }

    // SearchVector element types.
    let query_vector = parse_search_vector_elements(&input.search_vector)?;

    crate::search_vectors_params::check(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        input.search_condition_expression.as_deref(),
        input.projection_expression.as_deref(),
        limits,
    )?;

    let parsed = condition::parse(
        storage,
        account_id,
        input.search_condition_expression.as_deref(),
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
        input.projection_expression.as_deref(),
        limits,
    )
    .await?;

    Ok(Checked {
        input,
        query_vector,
        parsed,
        return_consumed_capacity,
    })
}

/// The member bounds: the `IndexName` length, the `SearchVector` length, the
/// `TableName` length of 1 to 1024 and a `TopK` below 1. The service lists
/// every one that fails in one message, in that order (measured on
/// 2026-12-25 in us-east-1, each request twice). A deployment whose maximum
/// table name length is above 1024 raises the `TableName` bound to it.
fn check_member_bounds(
    input: &SearchVectorsInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    use extenddb_core::validation::table_name_length::{
        MEMBER_MAX, MEMBER_TOO_LONG, MEMBER_TOO_SHORT,
    };
    let mut clauses: Vec<String> = Vec::new();
    clauses.extend(crate::index_name_length::index_name_length_clause(
        &input.index_name,
    ));
    clauses.extend(search_vector_length_clause(&input.search_vector));
    // Code points: 513 U+1F600 (1026 UTF-16 units) passes it on DynamoDB.
    let table_length = input.table_name.chars().count();
    if table_length == 0 || table_length > MEMBER_MAX.max(limits.max_table_name_length) {
        let bound = if table_length == 0 {
            MEMBER_TOO_SHORT
        } else {
            MEMBER_TOO_LONG
        };
        clauses.push(format!(
            "Value at 'TableName' failed to satisfy constraint: {bound}"
        ));
    }
    if input.top_k < 1 {
        clauses.push(
            "Value at 'TopK' failed to satisfy constraint: \
             Member must have value greater than or equal to 1"
                .to_owned(),
        );
    }
    if clauses.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        extenddb_core::error::validation_errors_detected(&clauses),
    ))
}

/// The name checks, after the member bounds and before every other check: a
/// bare table name outside the deployment's `[limits]` bounds, 3 to 255
/// characters by default, gets the service's length clause for 3 or 255, a
/// name outside the pattern the pattern clause, a table ARN
/// the ARN rules of `table_arn`, and then an `IndexName` outside the pattern
/// the pattern clause. Each answer is one clause with no count in front
/// (measured on 2026-12-25 in us-east-1, each request twice).
fn check_names(
    input: &SearchVectorsInput,
    limits: &LimitsConfig,
    table_arn: &(dyn Fn(&str) -> Result<(), DynamoDbError> + Sync),
) -> Result<(), DynamoDbError> {
    use extenddb_core::validation::table_name_length::{
        PATTERN_CLAUSE, length_clause, table_name_bounds,
    };
    let name = input.table_name.as_str();
    let one = |value: &str, location: &str, clause: &str| {
        DynamoDbError::ValidationException(format!(
            "Value '{value}' at '{location}' failed to satisfy constraint: {clause}"
        ))
    };
    if name.starts_with("arn:") {
        table_arn(name)?;
    } else if let Some(clause) = length_clause(name, table_name_bounds(limits)) {
        return Err(one(name, "tableName", clause));
    } else if !in_pattern(name) {
        return Err(one(name, "tableName", PATTERN_CLAUSE));
    }
    if !in_pattern(&input.index_name) {
        return Err(one(&input.index_name, "indexName", PATTERN_CLAUSE));
    }
    Ok(())
}

fn in_pattern(name: &str) -> bool {
    name.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')
}

fn is_missing_member(msg: &str) -> bool {
    REQUIRED
        .iter()
        .any(|member| msg == format!("missing field `{member}`"))
}

/// The members that `SearchVectorsInput` requires, in the order it declares
/// them. serde names the first one that is missing.
const REQUIRED: [&str; 4] = ["IndexName", "SearchVector", "TableName", "TopK"];

/// The error of a body that does not read as a [`SearchVectorsInput`].
///
/// The service answers a body that lacks one of the required members with a
/// `ValidationException` that reads ``missing field `<member>` at line L
/// column C``, where L and C are the line and byte column of the body's
/// closing brace: serde_json's text for a read of the body bytes (measured on
/// 2026-11-24, 2026-12-05 and 2026-12-24 in us-east-1, with line breaks,
/// carriage returns, tabs and multibyte characters). With `raw`, the bytes are
/// read again for that text. A read of the bytes that fails otherwise, such as
/// on a repeated member (#1690), or no `raw`, leaves the message at the member
/// name. Every other read failure keeps [`crate::deserialize_error`]'s answer.
fn read_error(e: serde_json::Error, raw: Option<&[u8]>) -> DynamoDbError {
    let msg = e.to_string();
    if is_missing_member(&msg) {
        let positioned = raw
            .and_then(|raw| {
                read_request(|| serde_json::from_slice::<SearchVectorsInput>(raw)).err()
            })
            .map(|e| e.to_string())
            .filter(|text| text.starts_with(&format!("{msg} at line ")));
        return DynamoDbError::ValidationException(positioned.unwrap_or(msg));
    }
    crate::deserialize_error(e)
}

/// Check the length bounds of a `SearchVector` (1..=`MAX_SEARCH_VECTOR_LENGTH`).
#[cfg(test)]
pub(super) fn check_search_vector_length(values: &[AttributeValue]) -> Result<(), DynamoDbError> {
    match search_vector_length_clause(values) {
        None => Ok(()),
        Some(clause) => Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: {clause}"
        ))),
    }
}

/// The clause of a `SearchVector` outside its length bounds, or `None`.
fn search_vector_length_clause(values: &[AttributeValue]) -> Option<String> {
    let bound = if values.is_empty() {
        "greater than or equal to 1".to_owned()
    } else if values.len() > MAX_SEARCH_VECTOR_LENGTH {
        format!("less than or equal to {MAX_SEARCH_VECTOR_LENGTH}")
    } else {
        return None;
    };
    Some(format!(
        "Value at 'SearchVector' failed to satisfy constraint: Member must have length {bound}"
    ))
}

/// Convert a `SearchVector` into `f32`. Every element must be a finite
/// number. The length is checked by [`check_member_bounds`], which
/// runs ahead of this.
pub(super) fn parse_search_vector_elements(
    values: &[AttributeValue],
) -> Result<Vec<f32>, DynamoDbError> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        match v {
            AttributeValue::N(n) => {
                let f = n.parse::<f32>().map_err(|_| {
                    DynamoDbError::ValidationException(
                        "Search vector contains invalid values. All values in the search vector must be a 32-bit floating-point number attribute".to_owned(),
                    )
                })?;
                if !f.is_finite() {
                    return Err(DynamoDbError::ValidationException(
                        "Search vector contains invalid values. All values in the search vector must be a 32-bit floating-point number attribute".to_owned(),
                    ));
                }
                out.push(f);
            }
            _ => {
                return Err(DynamoDbError::ValidationException(
                    "Search vector contains invalid values. All values in the search vector must be a 32-bit floating-point number attribute".to_owned(),
                ));
            }
        }
    }
    Ok(out)
}
