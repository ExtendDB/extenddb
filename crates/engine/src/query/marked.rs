// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Query` checks the server makes before the IAM decision, each fault
//! marked with whether the server made that check there before #1191.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::QueryInput;

use super::request_checks::{
    CheckedQuery, check_input, duplicate_or_invalid_select, without_invalid_select,
};

/// [`super::check_query_request`] for a body the deserializer reads, with
/// each fault marked `true` when `validate_query_request_body` or
/// [`super::refuse_duplicate_key_condition`] gives it too: the checks the
/// server made before the IAM decision before [`super::check_query_request`]
/// ran there. `names` is the body's `ExpressionAttributeNames` without the
/// `#`. The mark reads the key condition and `Select`, and the checks then
/// read them again, as [`super::refuse_duplicate_key_condition`] and the
/// handler did; each check that can refuse the request runs once.
///
/// A body with a member the deserializer refuses for its JSON type (see
/// `wrong_type_members`) gets those two checks and nothing else, so every
/// principal gets the answer it got before: `Ok(None)` when they pass, and
/// the handler checks the body after the decision. One such member is
/// checked here as every other fault is: an `ExpressionAttributeNames` value
/// of another JSON type, which #1191 records the service answering with
/// `SerializationException` for a principal with no Allow and principals
/// fenced by `dynamodb:LeadingKeys` (us-east-1, 2026-11-19).
///
/// # Errors
///
/// The error [`super::check_query_request`] returns, and its mark.
pub fn check_query_request_marked(
    mut body: Value,
    names: &HashMap<String, String>,
    limits: &LimitsConfig,
) -> Result<Option<CheckedQuery>, (DynamoDbError, bool)> {
    if let Err(fault) = crate::query_key_values::validate_query_request_body(&body) {
        return Err((fault, true));
    }
    let earlier = duplicate_or_invalid_select(&body, names, limits);
    let select_check = without_invalid_select(&mut body);
    match QueryInput::deserialize(&body) {
        Ok(input) => check_input(input, select_check, limits)
            .map(|checked| Some(CheckedQuery(checked)))
            .map_err(|fault| (fault, earlier)),
        Err(err) => {
            let fault = select_check
                .err()
                .unwrap_or_else(|| crate::deserialize_error(err));
            if earlier {
                return Err((fault, true));
            }
            let refused = crate::wrong_type::wrong_type_members::<QueryInput>(&body, &[]);
            if refused.is_empty() || refused == ["ExpressionAttributeNames"] {
                Err((fault, false))
            } else {
                Ok(None)
            }
        }
    }
}
