// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member checks of a `PutItem`, `UpdateItem` or `DeleteItem` that the
//! service reads in its older form. The HTTP server reads a request in that
//! form when the members that the operation reads hold 128 JSON levels or
//! more (`crates/server/src/handler/expected_nesting.rs`), and makes these
//! checks before any other.
//!
//! In that form the service lists every member fault in one message, in a
//! fixed order for each operation ([`PUT_ITEM`], [`UPDATE_ITEM`] and
//! [`DELETE_ITEM`]): an enum member outside its value set, at its member path
//! and with the value set in the order it lists there; a missing or null
//! `Item` or `Key`; and a missing or null `TableName`, or one of 0 or more
//! than 1024 UTF-16 code units. When every member passes, it checks a
//! `TableName` that is not a table ARN against the name bounds, counted in
//! UTF-16 code units, and against the name pattern, ahead of every other
//! check of the request. A table ARN goes on to those checks. Measured in
//! us-east-1 on 2026-12-17, each request twice, on table names that no table
//! carries.

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::validation::table_name_length::{
    MEMBER_MAX, MEMBER_TOO_LONG, MEMBER_TOO_SHORT, PATTERN_CLAUSE, TOO_LONG, TOO_SHORT,
    table_name_bounds,
};
use extenddb_core::validation::validate_table_name_chars;
use serde_json::Value;

use crate::request_limits::Found;

/// A member that the older form checks.
#[derive(Clone, Copy)]
enum Member {
    ReturnValues,
    ConditionalOperator,
    Item,
    Key,
    OnFailure,
    ConsumedCapacity,
    CollectionMetrics,
    TableName,
}

use Member::{
    CollectionMetrics, ConditionalOperator, ConsumedCapacity, Item, Key, OnFailure, ReturnValues,
    TableName,
};

/// The order of the member faults of a `PutItem`.
const PUT_ITEM: &[Member] = &[
    ReturnValues,
    ConditionalOperator,
    Item,
    OnFailure,
    ConsumedCapacity,
    CollectionMetrics,
    TableName,
];

/// The order of the member faults of an `UpdateItem`.
const UPDATE_ITEM: &[Member] = &[
    ConsumedCapacity,
    TableName,
    ReturnValues,
    ConditionalOperator,
    OnFailure,
    CollectionMetrics,
    Key,
];

/// The order of the member faults of a `DeleteItem`.
const DELETE_ITEM: &[Member] = &[
    ReturnValues,
    ConditionalOperator,
    OnFailure,
    ConsumedCapacity,
    CollectionMetrics,
    Key,
    TableName,
];

/// The values of `ConditionalOperator` in the order of this form. The typed
/// read lists `[AND, OR]`, as the service does for a shallower request.
const CONDITIONAL_OPERATORS: &[&str] = &["OR", "AND"];

const TABLE_NAME: &str = "tableName";

/// Check the members of a `PutItem`, `UpdateItem` or `DeleteItem` body that
/// the service reads in its older form (see the module docs). Any other
/// operation passes.
///
/// # Errors
///
/// `ValidationException` that lists each member fault, or else each fault
/// of a table name that is not a table ARN.
pub fn check_older_form_members(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let members = match operation {
        "PutItem" => PUT_ITEM,
        "UpdateItem" => UPDATE_ITEM,
        "DeleteItem" => DELETE_ITEM,
        _ => return Ok(()),
    };
    let absent = |member: &str| body.get(member).is_none_or(Value::is_null);
    let name = body.get("TableName").and_then(Value::as_str);
    let units = name.map_or(0, |name| name.encode_utf16().count());
    let (min, max) = table_name_bounds(limits);
    let mut found = Found::default();
    for member in members {
        match member {
            ReturnValues => found.one_of(
                body.get("ReturnValues"),
                "returnValues",
                crate::RETURN_VALUES_LISTED,
            ),
            ConditionalOperator => found.one_of(
                body.get("ConditionalOperator"),
                "conditionalOperator",
                CONDITIONAL_OPERATORS,
            ),
            Item if absent("Item") => found.null("item"),
            Key if absent("Key") => found.null("key"),
            Item | Key => {}
            OnFailure => found.on_failure(body, "returnValuesOnConditionCheckFailure"),
            ConsumedCapacity => found.consumed_capacity(body),
            CollectionMetrics => found.one_of(
                body.get("ReturnItemCollectionMetrics"),
                "returnItemCollectionMetrics",
                crate::COLLECTION_METRICS_VALUES,
            ),
            TableName if absent("TableName") => found.null(TABLE_NAME),
            TableName => match name {
                Some(name) if units == 0 => found.add(name, TABLE_NAME, MEMBER_TOO_SHORT),
                Some(name) if units > MEMBER_MAX.max(max) => {
                    found.add(name, TABLE_NAME, MEMBER_TOO_LONG);
                }
                _ => {}
            },
        }
    }
    found.into_result()?;
    let Some(name) = name.filter(|name| !name.starts_with("arn:")) else {
        return Ok(());
    };
    let mut found = Found::default();
    if units < min {
        found.add(name, TABLE_NAME, TOO_SHORT);
    } else if units > max {
        found.add(name, TABLE_NAME, TOO_LONG);
    }
    if validate_table_name_chars(name).is_err() {
        found.add(name, TABLE_NAME, PATTERN_CLAUSE);
    }
    found.into_result()
}

#[cfg(test)]
mod tests {
    use super::check_older_form_members;
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::json;

    #[test]
    fn a_table_arn_passes_the_name_checks() {
        // A `PutItem` with no other fault, and the answer of the name checks.
        // The service answered the ARN row with the nesting text of the
        // request's deep value (measured 2026-12-17, us-east-1).
        let arn = "arn:aws:dynamodb:us-east-1:123456789012:table/t";
        let refused = "2 validation errors detected: Value 'a!' at 'tableName' failed to \
             satisfy constraint: Member must have length greater than or equal to 3; \
             Value 'a!' at 'tableName' failed to satisfy constraint: Member must satisfy \
             regular expression pattern: [a-zA-Z0-9_.-]+";
        let rows = [(arn, None), ("a!", Some(refused))];
        for (name, refusal) in rows {
            let body = json!({"TableName": name, "Item": {"pk": {"S": "a"}}});
            let answer = check_older_form_members("PutItem", &body, &LimitsConfig::default());
            match (answer, refusal) {
                (Ok(()), None) => {}
                (Err(DynamoDbError::ValidationException(message)), Some(refusal)) => {
                    assert_eq!(message, refusal, "{name}");
                }
                (answer, _) => panic!("{name}: {answer:?}"),
            }
        }
    }
}
