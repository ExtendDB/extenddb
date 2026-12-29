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
/// The fields are declared in the alphabetical order of their member names.
/// serde names the first missing field in declaration order, and the service
/// names the first missing one of `IndexName`, `SearchVector`, `TableName`,
/// `TopK` in that order (measured on 2026-12-07 in us-east-1). serde also
/// reads a JSON array body by position in declaration order, as the service
/// does in this order (measured on 2026-12-25 in us-east-1).
#[derive(Debug, Clone, Deserialize)]
pub(super) struct SearchVectorsInput {
    #[serde(rename = "ExpressionAttributeNames")]
    pub(super) expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(rename = "ExpressionAttributeValues")]
    pub(super) expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "IndexName")]
    pub(super) index_name: String,
    #[serde(rename = "ProjectionExpression")]
    pub(super) projection_expression: Option<String>,
    #[serde(rename = "ReturnConsumedCapacity", default)]
    pub(super) return_consumed_capacity: Option<String>,
    #[serde(rename = "SearchConditionExpression")]
    pub(super) search_condition_expression: Option<String>,
    #[serde(rename = "SearchVector")]
    pub(super) search_vector: Vec<AttributeValue>,
    #[serde(rename = "TableName")]
    pub(super) table_name: String,
    #[serde(rename = "TopK")]
    pub(super) top_k: i64,
}

/// Read the body. serde reads the members in key order (as written with
/// `serde_json/preserve_order`), so the first wrong-typed member answers, or
/// else the first missing member in declaration order. A missing member
/// answers only after every member was read without a type error.
/// `ReturnConsumedCapacity` is read as text and checked in [`check`], right
/// after the `TopK` lower bound. A `null` reads as a left-out member. The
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
) -> Result<Checked, DynamoDbError> {
    let input = read(body).map_err(|e| read_error(e, raw))?;

    crate::vector_gate::ensure_search_supported(storage.as_vector_search())?;

    // Request-shape validation runs before the table lookup, so a malformed
    // request against a missing table reports the validation error rather than
    // ResourceNotFound.

    crate::check_index_name_length(&input.index_name)?;

    // SearchVector length.
    check_search_vector_length(&input.search_vector)?;

    // TopK lower bound, with the standard constraint message.
    if input.top_k < 1 {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value at 'TopK' failed to satisfy constraint: \
             Member must have value greater than or equal to 1"
                .to_owned(),
        ));
    }

    // ReturnConsumedCapacity, right after the TopK lower bound: the service
    // answers its enum error after these checks and before the ones below.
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

/// Whether the body lacks a required member. The server calls this ahead of
/// the table name gate, because the service names the missing member before
/// it refuses the table or index name. It looks at the keys only, so it does
/// not read the body.
pub(super) fn lacks_required_member(body: &Value) -> bool {
    body.as_object()
        .is_some_and(|members| REQUIRED.iter().any(|member| !members.contains_key(*member)))
}

fn is_missing_member(msg: &str) -> bool {
    REQUIRED
        .iter()
        .any(|member| msg == format!("missing field `{member}`"))
}

/// The members of `SearchVectorsInput`, in the order it declares them.
const MEMBERS: [&str; 9] = [
    "ExpressionAttributeNames",
    "ExpressionAttributeValues",
    "IndexName",
    "ProjectionExpression",
    "ReturnConsumedCapacity",
    "SearchConditionExpression",
    "SearchVector",
    "TableName",
    "TopK",
];

/// A body that is an array of nine values, as the object that names each
/// value by its position in [`MEMBERS`], `null`s kept. The service reads such
/// a body as that object, ahead of its name checks and its authorization
/// (measured 2026-12-25). Any other body is returned as it is, and an array
/// of another length gets the read error of [`read`].
pub(super) fn array_as_object(body: Value) -> Value {
    match body {
        Value::Array(values) if values.len() == MEMBERS.len() => Value::Object(
            MEMBERS
                .iter()
                .map(|member| (*member).to_owned())
                .zip(values)
                .collect(),
        ),
        other => other,
    }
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
pub(super) fn check_search_vector_length(values: &[AttributeValue]) -> Result<(), DynamoDbError> {
    if values.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value at 'SearchVector' failed to satisfy constraint: \
             Member must have length greater than or equal to 1"
                .to_owned(),
        ));
    }
    if values.len() > MAX_SEARCH_VECTOR_LENGTH {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value at 'SearchVector' failed to satisfy constraint: \
             Member must have length less than or equal to {MAX_SEARCH_VECTOR_LENGTH}"
        )));
    }
    Ok(())
}

/// Convert a `SearchVector` into `f32`. Every element must be a finite
/// number. The length is checked by [`check_search_vector_length`], which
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
