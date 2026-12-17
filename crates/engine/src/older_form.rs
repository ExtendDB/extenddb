// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member checks of a `PutItem`, `UpdateItem` or `DeleteItem` that the
//! service reads in its older form. The HTTP server makes them for a request
//! whose members that the operation reads hold 128 JSON levels or more
//! (`crates/server/src/handler/expected_nesting.rs`).

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{DeleteItemInput, PutItemInput, UpdateItemInput};
use extenddb_core::validation::table_name_length::{
    MEMBER_MAX, MEMBER_TOO_LONG, MEMBER_TOO_SHORT, PATTERN_CLAUSE, count_clause, table_name_bounds,
};
use extenddb_core::validation::validate_table_name_chars;
use serde_json::{Map, Value};

use crate::request_limits::Found;

/// A member that the older form checks, or the members of the entries of a
/// map member.
#[derive(Clone, Copy)]
enum Member {
    ReturnValues,
    ConditionalOperator,
    Item,
    Key,
    OnFailure,
    /// The `ComparisonOperator` of each `Expected` entry.
    ExpectedOperators,
    /// The `Action` of each `AttributeUpdates` entry.
    UpdateActions,
    ConsumedCapacity,
    CollectionMetrics,
    TableName,
}

use Member::{
    CollectionMetrics, ConditionalOperator, ConsumedCapacity, ExpectedOperators, Item, Key,
    OnFailure, ReturnValues, TableName, UpdateActions,
};

/// The order of the member faults of a `PutItem`.
const PUT_ITEM: &[Member] = &[
    ReturnValues,
    ConditionalOperator,
    Item,
    OnFailure,
    ExpectedOperators,
    ConsumedCapacity,
    CollectionMetrics,
    TableName,
];

/// The order of the member faults of an `UpdateItem`.
const UPDATE_ITEM: &[Member] = &[
    ExpectedOperators,
    ConsumedCapacity,
    TableName,
    ReturnValues,
    ConditionalOperator,
    OnFailure,
    UpdateActions,
    CollectionMetrics,
    Key,
];

/// The order of the member faults of a `DeleteItem`.
const DELETE_ITEM: &[Member] = &[
    ReturnValues,
    ConditionalOperator,
    OnFailure,
    ExpectedOperators,
    ConsumedCapacity,
    CollectionMetrics,
    Key,
    TableName,
];

/// The values of `ConditionalOperator` in the order of this form. The typed
/// read lists `[AND, OR]`, as the service does for a shallower request.
const CONDITIONAL_OPERATORS: &[&str] = &["OR", "AND"];

/// The values of an `Expected` entry's `ComparisonOperator`, in the order of
/// this form.
const COMPARISON_OPERATORS: &[&str] = &[
    "IN",
    "NULL",
    "BETWEEN",
    "LT",
    "NOT_CONTAINS",
    "EQ",
    "GT",
    "NOT_NULL",
    "NE",
    "LE",
    "BEGINS_WITH",
    "GE",
    "CONTAINS",
];

/// The values of an `AttributeUpdates` entry's `Action`, in the order of
/// this form.
const UPDATE_ACTIONS: &[&str] = &["ADD", "DELETE", "PUT"];

/// The members whose value the typed read refuses when it is outside the
/// member's value set.
const ENUM_MEMBERS: &[&str] = &[
    "ReturnValues",
    "ConditionalOperator",
    "ReturnValuesOnConditionCheckFailure",
    "ReturnConsumedCapacity",
    "ReturnItemCollectionMetrics",
];

const TABLE_NAME: &str = "tableName";

/// The typed read of an operation's request body, for [`typed_read_body`].
type TypedRead = fn(Value) -> serde_json::Result<()>;

/// Check the members of a `PutItem`, `UpdateItem` or `DeleteItem` body that
/// the service reads in its older form. Any other operation passes.
///
/// The service lists every member fault in one message, in a fixed order for
/// each operation ([`PUT_ITEM`], [`UPDATE_ITEM`] and [`DELETE_ITEM`]): an enum
/// member outside its value set, at its member path and with the value set in
/// the order it lists there, the entries of `Expected` and `AttributeUpdates`
/// in the order the request lists them; a missing or null `Item` or `Key`; and
/// a missing or null `TableName`, or one of 0 or more than 1024 UTF-16 code
/// units. When every member passes, it checks a `TableName` that is not a
/// table ARN against the name bounds, counted in UTF-16 code units, and the
/// name pattern. A member of the wrong JSON type, anywhere in the request,
/// gets the `SerializationException` of the typed read instead, so such a
/// request passes here. Measured in us-east-1 on 2026-12-17, each request
/// twice, on table names that no table carries.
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
    let (members, read): (&[Member], TypedRead) = match operation {
        "PutItem" => (PUT_ITEM, |body| {
            serde_json::from_value::<PutItemInput>(body).map(drop)
        }),
        "UpdateItem" => (UPDATE_ITEM, |body| {
            serde_json::from_value::<UpdateItemInput>(body).map(drop)
        }),
        "DeleteItem" => (DELETE_ITEM, |body| {
            serde_json::from_value::<DeleteItemInput>(body).map(drop)
        }),
        _ => return Ok(()),
    };
    let absent = |member: &str| body.get(member).is_none_or(Value::is_null);
    let name = body.get("TableName").and_then(Value::as_str);
    let units = name.map_or(0, |name| name.encode_utf16().count());
    let bounds = table_name_bounds(limits);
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
            ExpectedOperators => entries(
                &mut found,
                body,
                ("Expected", "expected"),
                ("ComparisonOperator", "comparisonOperator"),
                COMPARISON_OPERATORS,
            ),
            UpdateActions => entries(
                &mut found,
                body,
                ("AttributeUpdates", "attributeUpdates"),
                ("Action", "action"),
                UPDATE_ACTIONS,
            ),
            ConsumedCapacity => found.consumed_capacity(body),
            CollectionMetrics => found.one_of(
                body.get("ReturnItemCollectionMetrics"),
                "returnItemCollectionMetrics",
                crate::COLLECTION_METRICS_VALUES,
            ),
            TableName if absent("TableName") => found.null(TABLE_NAME),
            TableName => match name {
                Some(name) if units == 0 => found.add(name, TABLE_NAME, MEMBER_TOO_SHORT),
                Some(name) if units > MEMBER_MAX.max(bounds.1) => {
                    found.add(name, TABLE_NAME, MEMBER_TOO_LONG);
                }
                _ => {}
            },
        }
    }
    let answer = found.into_result().and_then(|()| match name {
        Some(name) if !name.starts_with("arn:") => {
            let mut found = Found::default();
            if let Some(clause) = count_clause(units, bounds) {
                found.add(name, TABLE_NAME, clause);
            }
            if validate_table_name_chars(name).is_err() {
                found.add(name, TABLE_NAME, PATTERN_CLAUSE);
            }
            found.into_result()
        }
        _ => Ok(()),
    });
    if answer.is_err()
        && let Err(e) = read(typed_read_body(body))
        && matches!(
            crate::deserialize_error(e),
            DynamoDbError::SerializationException(_)
        )
    {
        return Ok(());
    }
    answer
}

/// The fault of the `field` of each entry of the map member `map`, as
/// [`Found::one_of`] reads it, at `<map>.<entry>.member.<field>`. Each pair
/// holds the member's name in the request and in the fault.
fn entries(
    found: &mut Found,
    body: &Value,
    (map, map_path): (&str, &str),
    (field, field_path): (&str, &str),
    values: &[&str],
) {
    let entries = body
        .get(map)
        .and_then(Value::as_object)
        .into_iter()
        .flatten();
    for (entry, value) in entries {
        found.one_of(
            value.get(field),
            &format!("{map_path}.{entry}.member.{field_path}"),
            values,
        );
    }
}

/// `body` for the typed read that tells a member of the wrong JSON type: the
/// [`ENUM_MEMBERS`] whose values are strings or null are left out, and a
/// missing or null `TableName`, `Item` or `Key` is filled in. The typed read
/// refuses those values with the texts of the newer form, and this check
/// lists them itself.
fn typed_read_body(body: &Value) -> Value {
    let mut members = body.as_object().cloned().unwrap_or_default();
    members.retain(|member, value| {
        !(ENUM_MEMBERS.contains(&member.as_str()) && (value.is_string() || value.is_null()))
    });
    for (member, filler) in [
        ("TableName", Value::String("t".to_owned())),
        ("Item", Value::Object(Map::new())),
        ("Key", Value::Object(Map::new())),
    ] {
        if members.get(member).is_none_or(Value::is_null) {
            members.insert(member.to_owned(), filler);
        }
    }
    Value::Object(members)
}

#[cfg(test)]
mod tests {
    use super::check_older_form_members;
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::json;

    #[test]
    fn a_table_arn_and_a_member_of_another_kind_pass() {
        // `PutItem` bodies, and the answer of the checks. The service answered
        // the ARN row with the nesting text of the request's deep value, and
        // a `ReturnValues` number beside an operator fault with
        // `SerializationException` (measured 2026-12-17, us-east-1).
        let refused = "2 validation errors detected: Value 'a!' at 'tableName' failed to \
             satisfy constraint: Member must have length greater than or equal to 3; \
             Value 'a!' at 'tableName' failed to satisfy constraint: Member must satisfy \
             regular expression pattern: [a-zA-Z0-9_.-]+";
        let key = json!({"pk": {"S": "a"}});
        let rows = [
            (
                json!({"TableName": "arn:aws:dynamodb:us-east-1:123456789012:table/t", "Item": key}),
                None,
            ),
            (json!({"TableName": "a!", "Item": key}), Some(refused)),
            (
                json!({"TableName": "t", "Item": key, "ReturnValues": 5, "ConditionalOperator": "XOR"}),
                None,
            ),
        ];
        for (body, refusal) in rows {
            let answer = check_older_form_members("PutItem", &body, &LimitsConfig::default());
            match (answer, refusal) {
                (Ok(()), None) => {}
                (Err(DynamoDbError::ValidationException(message)), Some(refusal)) => {
                    assert_eq!(message, refusal, "{body}");
                }
                (answer, _) => panic!("{body}: {answer:?}"),
            }
        }
    }
}
