// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `SearchVectors` request body and the checks that need no table.

use std::collections::HashMap;
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, ReturnConsumedCapacity};
use extenddb_storage::StorageEngine;

use super::condition;

/// Minimum length of a vector index name.
pub(super) const MIN_INDEX_NAME_LENGTH: usize = 3;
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
    #[serde(
        rename = "ReturnConsumedCapacity",
        default,
        deserialize_with = "text_not_null"
    )]
    pub(super) return_consumed_capacity: Option<String>,
}

/// Read a member that may be left out but not set to `null`: a present value
/// must be a string. Without this, serde reads `null` as an absent member.
fn text_not_null<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

/// Read the body. serde reads the members in key order (as written with
/// `serde_json/preserve_order`), so the first wrong-typed member answers, or
/// else the first missing member in declaration order. A missing member
/// answers only after every member was read without a type error.
/// `ReturnConsumedCapacity` is read as text (`null` is refused) and checked
/// last, in [`check`], so a value outside its set answers after the other
/// members. The review of #1842 measured the service answering a wrong-typed
/// member and a `TopK` of 0 ahead of that enum error. The other faults in the
/// body (index name length, search vector length, `TopK` above 100, the
/// expressions and their maps) are checked in the same place and were not
/// measured.
fn read(body: &Value) -> Result<SearchVectorsInput, serde_json::Error> {
    SearchVectorsInput::deserialize(body)
}

/// A `SearchVectors` request whose checks that need no table passed.
pub(super) struct Checked {
    pub(super) input: SearchVectorsInput,
    pub(super) query_vector: Vec<f32>,
    pub(super) parsed: condition::Parsed,
    pub(super) return_consumed_capacity: ReturnConsumedCapacity,
}

/// Check a `SearchVectors` request as far as the checks need no table.
///
/// # Errors
///
/// Returns the error of the first failed check.
pub(super) async fn check(
    body: &Value,
    storage: &Arc<dyn StorageEngine>,
    account_id: &str,
    limits: &LimitsConfig,
) -> Result<Checked, DynamoDbError> {
    let input = read(body).map_err(read_error)?;

    crate::vector_gate::ensure_search_supported(storage.as_vector_search())?;

    // Request-shape validation runs before the table lookup, so a malformed
    // request against a missing table reports the validation error rather than
    // ResourceNotFound.

    // IndexName length.
    if input.index_name.len() < MIN_INDEX_NAME_LENGTH {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value at 'IndexName' failed to satisfy constraint: \
             Member must have length greater than or equal to {MIN_INDEX_NAME_LENGTH}"
        )));
    }

    // SearchVector length and element types.
    let query_vector = parse_search_vector(&input.search_vector)?;

    // TopK bounds. The lower bound reports the standard constraint message; the
    // upper bound reports the documented range message.
    if input.top_k < 1 {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value at 'TopK' failed to satisfy constraint: \
             Member must have value greater than or equal to 1"
                .to_owned(),
        ));
    }
    if input.top_k > MAX_TOP_K {
        return Err(DynamoDbError::ValidationException(format!(
            "Provided TopK value '{}' is out of valid range. \
             The value must be between 1 and {MAX_TOP_K} inclusive",
            input.top_k
        )));
    }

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

    // Last, so that any other fault in the body answers first.
    let return_consumed_capacity = match input.return_consumed_capacity.as_deref() {
        None => ReturnConsumedCapacity::default(),
        Some(value) => ReturnConsumedCapacity::deserialize(Value::String(value.to_owned()))
            .map_err(read_error)?,
    };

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

/// The members that `SearchVectorsInput` requires, in the order it declares
/// them. serde names the first one that is missing.
const REQUIRED: [&str; 4] = ["IndexName", "SearchVector", "TableName", "TopK"];

/// The error of a body that does not read as a [`SearchVectorsInput`].
///
/// The service answers a body that lacks one of the required members with a
/// `ValidationException` that reads ``missing field `<member>` ``, followed by
/// the position of the body's closing brace (measured on 2026-11-24 and
/// 2026-12-05 in us-east-1). The body reaches this check parsed, so the
/// position is not known here and the message ends at the member name. Every
/// other read failure keeps [`crate::deserialize_error`]'s answer.
fn read_error(e: serde_json::Error) -> DynamoDbError {
    let msg = e.to_string();
    if is_missing_member(&msg) {
        return DynamoDbError::ValidationException(msg);
    }
    crate::deserialize_error(e)
}

/// Validate a `SearchVector` and convert it into `f32`.
///
/// Checks the length bounds (1..=`MAX_SEARCH_VECTOR_LENGTH`) and that every
/// element is a finite number before converting.
pub(super) fn parse_search_vector(values: &[AttributeValue]) -> Result<Vec<f32>, DynamoDbError> {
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
