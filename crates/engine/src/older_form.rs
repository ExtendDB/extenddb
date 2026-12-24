// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member checks of a `PutItem`, `UpdateItem` or `DeleteItem` that the
//! service reads in its older form. The HTTP server makes them for a request
//! whose members that the operation reads hold 128 JSON levels or more
//! (`crates/server/src/handler/expected_nesting.rs`).

use std::iter::once;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::map_order::hash_map_order;
use extenddb_core::serde_helpers::check_types;
use extenddb_core::types::{
    AttributeValueUpdate, DeleteItemInput, ExpectedAttributeValue, GetItemInput, PutItemInput,
    UpdateItemInput, decode_base64, decode_padded_base64,
};
use extenddb_core::validation::table_name_length::{
    MEMBER_MAX, MEMBER_TOO_LONG, MEMBER_TOO_SHORT, PATTERN_CLAUSE, count_clause, table_name_bounds,
};
use extenddb_core::validation::validate_table_name_chars;
use serde::de::DeserializeOwned;
use serde::de::value::MapDeserializer;
use serde::{Deserialize, Deserializer};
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
pub(crate) const COMPARISON_OPERATORS: &[&str] = &[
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

/// The values of an `AttributeUpdates` entry's `Action`, in the order that
/// both forms list them.
pub(crate) const UPDATE_ACTIONS: &[&str] = &["ADD", "DELETE", "PUT"];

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

/// How a `B` text or a `BS` member is decoded.
type Decode = fn(&str) -> Result<Vec<u8>, String>;

/// The `SerializationException` of a `GetItem`, `PutItem`, `UpdateItem` or
/// `DeleteItem` body that holds a value of the wrong JSON type, or `None`.
/// The service gives it ahead of every check of the table name, its length,
/// its pattern and a table ARN of another account, and ahead of the IAM
/// decision (measured in us-east-1 on 2026-12-24, each request twice, for a
/// string or a number in place of a map or a string, at the top level and in
/// an attribute value, for a `B` text that does not decode and for a
/// `TableName` that is absent or null). It reads a `B` text as an item does,
/// with its `=` padding left out or cut short. An enum member outside its
/// value set, a `ConsistentRead` text that reads as a boolean, a null
/// attribute value, an unknown or second type descriptor and an empty
/// attribute value are no fault here: the service answers the table name
/// first for each (measured the same day). The answer is ExtendDB's text, as
/// for the same fault beside a valid name (#1012).
pub fn single_item_type_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    match operation {
        "GetItem" => type_fault::<GetItemInput>(body, "Key", false, decode_base64),
        "PutItem" => type_fault::<PutItemInput>(body, "Item", false, decode_base64),
        "UpdateItem" => type_fault::<UpdateItemInput>(body, "Key", true, decode_base64),
        "DeleteItem" => type_fault::<DeleteItemInput>(body, "Key", false, decode_base64),
        _ => None,
    }
}

/// Check the members of a `PutItem`, `UpdateItem` or `DeleteItem` body that
/// the service reads in its older form. Any other operation passes.
///
/// The service lists every member fault in one message, in a fixed order for
/// each operation ([`PUT_ITEM`], [`UPDATE_ITEM`] and [`DELETE_ITEM`]): an enum
/// member outside its value set, at its member path and with the value set in
/// the order it lists there, the entries of `Expected` and `AttributeUpdates`
/// in the order of [`hash_map_order`]; a missing or null `Item` or `Key`; and
/// a missing or null `TableName`, or one of 0 or more than 1024 code points.
/// When every member passes, it checks a `TableName` of more than 1024 UTF-16
/// code units, and then a `TableName` that is not a table ARN against the
/// name bounds, counted in UTF-16 code units, and the name pattern. A request
/// with a fault here and a value of the wrong JSON type gets the
/// `SerializationException` of [`type_fault`] instead. Measured in us-east-1
/// on 2026-12-17, each request twice, on table names that no table carries.
///
/// # Errors
///
/// `ValidationException` that lists each member fault, or else the 1024
/// fault of a `TableName` of more than 1024 UTF-16 code units, table ARNs
/// included, or each fault of a table name that is not a table ARN, or the
/// `SerializationException` of [`type_fault`].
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
                Some(name) if name.chars().count() > MEMBER_MAX.max(bounds.1) => {
                    found.add(name, TABLE_NAME, MEMBER_TOO_LONG);
                }
                _ => {}
            },
        }
    }
    let answer = found.into_result().and_then(|()| {
        let mut found = Found::default();
        match name {
            Some(name) if units > MEMBER_MAX.max(bounds.1) => {
                found.add(name, TABLE_NAME, MEMBER_TOO_LONG);
            }
            Some(name) if !name.starts_with("arn:") => {
                if let Some(clause) = count_clause(units, bounds) {
                    found.add(name, TABLE_NAME, clause);
                }
                if validate_table_name_chars(name).is_err() {
                    found.add(name, TABLE_NAME, PATTERN_CLAUSE);
                }
            }
            _ => {}
        }
        found.into_result()
    });
    if answer.is_err() {
        let fault = match operation {
            "PutItem" => type_fault::<PutItemInput>(body, "Item", false, decode_padded_base64),
            "UpdateItem" => type_fault::<UpdateItemInput>(body, "Key", true, decode_padded_base64),
            _ => type_fault::<DeleteItemInput>(body, "Key", false, decode_padded_base64),
        };
        if let Some(fault) = fault {
            return Err(fault);
        }
    }
    answer
}

/// The fault of the `field` of each entry of the map member `map`, as
/// [`Found::one_of`] reads it, at `<map>.<entry>.member.<field>`, in the order
/// of [`hash_map_order`] (measured 2026-12-17 on maps of 2, 3, 4, 5 and 7
/// entries). Each pair holds the member's name in the request and in the
/// fault.
fn entries(
    found: &mut Found,
    body: &Value,
    (map, map_path): (&str, &str),
    (field, field_path): (&str, &str),
    values: &[&str],
) {
    let entries = body.get(map).and_then(Value::as_object);
    for (entry, value) in entries.map(hash_map_order).unwrap_or_default() {
        found.one_of(
            value.get(field),
            format_args!("{map_path}.{entry}.member.{field_path}"),
            values,
        );
    }
}

/// The `SerializationException` of the typed read of `body` as `T`, the
/// request of an operation whose `values` member (`Item` or `Key`) holds
/// attribute values, or `None` when the read finds no value of the wrong JSON
/// type. The service gives that exception ahead of the member faults (measured
/// 2026-12-17 for a number or a string in place of a string or a map, at the
/// top level and in an attribute value, and for a `B` value that does not
/// decode). With `updates` (`UpdateItem`), the entries of `AttributeUpdates`
/// are read too. The other two operations have no such member, and the
/// service lists the member faults beside it (measured 2026-12-17 on
/// `DeleteItem` and `PutItem` for an `Action` of 5).
///
/// The read takes one member at a time from the parsed body, and the
/// attribute values of a member through [`value_fault`], so it holds the
/// typed value of one member or entry field at most. The enum members this
/// check lists are left out when they are strings, and a null member is left
/// out, as a missing one is. A `TableName`, `Item` or `Key` that the member
/// read needs is an empty one.
fn type_fault<T: DeserializeOwned>(
    body: &Value,
    values: &str,
    updates: bool,
    decode: Decode,
) -> Option<DynamoDbError> {
    let name = Value::String(String::new());
    let empty = Value::Object(Map::new());
    let fillers = [("TableName", &name), ("Item", &empty), ("Key", &empty)];
    body.as_object()?.iter().find_map(|(member, value)| {
        let member = member.as_str();
        match (member, value.as_object()) {
            _ if value.is_null() || (ENUM_MEMBERS.contains(&member) && value.is_string()) => None,
            ("ConsistentRead", _)
                if value
                    .as_str()
                    .is_some_and(crate::query_key_values::reads_as_boolean) =>
            {
                None
            }
            (_, Some(map)) if member == values || member == "ExpressionAttributeValues" => {
                map.values().find_map(|value| value_fault(value, decode))
            }
            ("Expected", Some(map)) => map
                .values()
                .find_map(|entry| entry_fault::<ExpectedAttributeValue>(entry, decode)),
            ("AttributeUpdates", Some(map)) if updates => map
                .values()
                .find_map(|entry| entry_fault::<AttributeValueUpdate>(entry, decode)),
            _ => {
                let others = fillers.into_iter().filter(|(filler, _)| *filler != member);
                read_fault::<T>(MapDeserializer::new(once((member, value)).chain(others)))
            }
        }
    })
}

/// The fault of the typed read of `read` as `T` when it is a
/// `SerializationException`.
fn read_fault<'de, T: Deserialize<'de>>(
    read: impl Deserializer<'de, Error = serde_json::Error>,
) -> Option<DynamoDbError> {
    T::deserialize(read)
        .err()
        .map(crate::deserialize_error)
        .filter(|fault| matches!(fault, DynamoDbError::SerializationException(_)))
}

/// The `SerializationException` of [`check_types`] for the attribute value
/// `value`, or `None`. It decodes a `B` text or `BS` member with `decode`.
/// The older form decodes it with its `=` padding, as for a `PartiQL`
/// parameter: the service refuses `YQ` and `YQ=` in that form (measured
/// 2026-12-17). It finds a payload of the wrong JSON
/// type anywhere in `value`, the first in the order of the body. It reads a
/// null `value`, a null value of an `M` and a null item of an `L` as no
/// fault, and a type descriptor with a null payload as absent, and passes
/// over a type descriptor that it does not know. The service lists the
/// member faults beside these, and gives the exception for a payload of the
/// wrong JSON type before or after them in one value, in a list, in a set,
/// or two maps deep (measured 2026-12-17).
fn value_fault(value: &Value, decode: Decode) -> Option<DynamoDbError> {
    if value.is_null() {
        return None;
    }
    check_types(value, decode)
        .err()
        .map(crate::serialization_exception)
}

/// The `SerializationException` of an entry of `Expected` or
/// `AttributeUpdates` read as `E`, or `None`. Its `Value` and each item of its
/// `AttributeValueList` go through [`value_fault`], and each other field is
/// read alone. A null entry or field is left out, as a missing one is
/// (measured 2026-12-17).
fn entry_fault<E: DeserializeOwned>(entry: &Value, decode: Decode) -> Option<DynamoDbError> {
    if entry.is_null() {
        return None;
    }
    let Value::Object(fields) = entry else {
        return read_fault::<E>(entry);
    };
    fields
        .iter()
        .find_map(|(field, value)| match (field.as_str(), value) {
            (_, Value::Null) => None,
            ("Value", value) => value_fault(value, decode),
            ("AttributeValueList", Value::Array(list)) => {
                list.iter().find_map(|value| value_fault(value, decode))
            }
            (field, value) => read_fault::<E>(MapDeserializer::new(once((field, value)))),
        })
}

#[cfg(test)]
mod tests {
    use super::check_older_form_members;
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::json;

    #[test]
    fn a_table_arn_passes_and_a_value_of_another_kind_comes_first() {
        // `PutItem` bodies, and the answer of the checks: no fault, the
        // `ValidationException` text, or a `SerializationException`. The
        // service answered the ARN row with the nesting text of the request's
        // deep value, and the rows with a number in place of a string, and
        // without a `TableName`, with `SerializationException` (measured
        // 2026-12-17, us-east-1). An unknown type descriptor beside an
        // operator fault got the operator fault, and a number in place of a
        // string after it in one map got `SerializationException`.
        let refused = "2 validation errors detected: Value 'a!' at 'tableName' failed to \
             satisfy constraint: Member must have length greater than or equal to 3; \
             Value 'a!' at 'tableName' failed to satisfy constraint: Member must satisfy \
             regular expression pattern: [a-zA-Z0-9_.-]+";
        let operator = "1 validation error detected: Value 'XOR' at 'conditionalOperator' \
             failed to satisfy constraint: Member must satisfy enum value set: [OR, AND]";
        let key = json!({"pk": {"S": "a"}});
        let rows = [
            (
                json!({"TableName": "arn:aws:dynamodb:us-east-1:123456789012:table/t", "Item": key}),
                None,
            ),
            (json!({"TableName": "a!", "Item": key}), Some(refused)),
            (
                json!({"TableName": "t", "Item": key, "ReturnValues": 5, "ConditionalOperator": "XOR"}),
                Some(""),
            ),
            (json!({"Item": key, "ReturnValues": 5}), Some("")),
            (
                json!({"TableName": "t", "Item": {"pk": {"X": "a"}}, "ConditionalOperator": "XOR"}),
                Some(operator),
            ),
            (
                json!({
                    "TableName": "t",
                    "Item": {"pk": {"M": {"a": {"X": "a"}, "b": {"S": 5}}}},
                    "ConditionalOperator": "XOR"
                }),
                Some(""),
            ),
        ];
        for (body, refusal) in rows {
            let answer = check_older_form_members("PutItem", &body, &LimitsConfig::default());
            match (answer, refusal) {
                (Ok(()), None) | (Err(DynamoDbError::SerializationException(_)), Some("")) => {}
                (Err(DynamoDbError::ValidationException(message)), Some(refusal)) => {
                    assert_eq!(message, refusal, "{body}");
                }
                (answer, _) => panic!("{body}: {answer:?}"),
            }
        }
    }

    #[test]
    fn a_long_table_arn_gets_the_1024_fault_when_every_member_passes() {
        // A table ARN with 600 U+1F600 after `table/`: 646 code points and
        // 1246 UTF-16 code units. On a table ARN of the caller's account, the
        // service listed a member fault alone, and with no member fault it
        // answered the 1024 fault alone (measured 2026-12-17, us-east-1).
        let name = format!(
            "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
            "\u{1F600}".repeat(600)
        );
        let member = "1 validation error detected: Value 'BOGUS' at 'returnValues' failed to \
             satisfy constraint: Member must satisfy enum value set: [ALL_NEW, UPDATED_OLD, \
             ALL_OLD, NONE, UPDATED_NEW]"
            .to_owned();
        let length = format!(
            "1 validation error detected: Value '{name}' at 'tableName' failed to satisfy \
             constraint: Member must have length less than or equal to 1024"
        );
        let key = json!({"pk": {"S": "a"}});
        let rows = [
            (
                json!({"TableName": name, "Item": key, "ReturnValues": "BOGUS"}),
                member,
            ),
            (json!({"TableName": name, "Item": key}), length),
        ];
        for (body, refusal) in rows {
            let answer = check_older_form_members("PutItem", &body, &LimitsConfig::default());
            let Err(DynamoDbError::ValidationException(message)) = answer else {
                panic!("{answer:?}");
            };
            assert_eq!(message, refusal);
        }
    }

    #[test]
    fn the_first_type_fault_in_the_body_is_the_answer() {
        // `PutItem` bodies with a number for a string and a string for a
        // number set. The service answered the one written first, in the
        // `Item` and across `Item` and `ExpressionAttributeValues` (measured
        // 2026-12-17, us-east-1).
        let string = "S value must be a string";
        let set = "NS value must be an array";
        let values = json!({":v": {"NS": "1"}});
        let rows = [
            (
                json!({"Item": {"pk": {"S": "a"}, "a": {"S": 5}, "b": {"NS": "1"}}}),
                string,
            ),
            (
                json!({"Item": {"pk": {"S": "a"}, "b": {"NS": "1"}, "a": {"S": 5}}}),
                set,
            ),
            (
                json!({"Item": {"pk": {"S": "a"}, "x": {"S": 5}}, "ExpressionAttributeValues": values}),
                string,
            ),
            (
                json!({"ExpressionAttributeValues": values, "Item": {"pk": {"S": "a"}, "x": {"S": 5}}}),
                set,
            ),
        ];
        for (mut body, text) in rows {
            body["TableName"] = json!("t");
            body["ConditionalOperator"] = json!("XOR");
            let answer = check_older_form_members("PutItem", &body, &LimitsConfig::default());
            let Err(DynamoDbError::SerializationException(message)) = answer else {
                panic!("{body}: {answer:?}");
            };
            assert_eq!(
                message,
                format!("Start of structure or map found where not expected: {text}"),
                "{body}"
            );
        }
    }

    #[test]
    fn a_single_item_body_reads_its_type_faults_as_the_service_does() {
        // Each body with a name the service refuses. `true` is a type fault
        // the service answers ahead of that name, `false` a fault it answers
        // after it (measured 2026-12-24, us-east-1).
        let key = json!({"pk": {"S": "a"}});
        let rows = [
            ("PutItem", json!({"Item": "x"}), true),
            ("PutItem", json!({"Item": {"pk": "a"}}), true),
            ("PutItem", json!({"Item": {"pk": {"B": "!!"}}}), true),
            (
                "PutItem",
                json!({"Item": "x", "ReturnValues": "BOGUS"}),
                true,
            ),
            ("PutItem", json!({"Item": key, "Expected": "x"}), true),
            ("GetItem", json!({"Key": key, "ConsistentRead": "x"}), true),
            (
                "GetItem",
                json!({"Key": key, "ProjectionExpression": 5}),
                true,
            ),
            (
                "UpdateItem",
                json!({"Key": key, "UpdateExpression": 5}),
                true,
            ),
            ("DeleteItem", json!({"Key": {"pk": "a"}}), true),
            ("PutItem", json!({"Item": {"pk": {"B": "YQ"}}}), false),
            ("PutItem", json!({"Item": {"pk": {"X": "1"}}}), false),
            ("PutItem", json!({"Item": {"pk": null}}), false),
            (
                "PutItem",
                json!({"Item": key, "ReturnValues": "BOGUS"}),
                false,
            ),
            ("PutItem", json!({"Item": key, "Bogus": 5}), false),
            (
                "GetItem",
                json!({"Key": key, "ConsistentRead": "true"}),
                false,
            ),
            ("Query", json!({"Limit": "x"}), false),
        ];
        for (operation, mut body, fault) in rows {
            body["TableName"] = json!("ab");
            let answer = super::single_item_type_fault(operation, &body);
            assert_eq!(
                matches!(answer, Some(DynamoDbError::SerializationException(_))),
                fault,
                "{operation} {body}: {answer:?}"
            );
            assert!(fault || answer.is_none(), "{operation} {body}: {answer:?}");
        }
    }
}
