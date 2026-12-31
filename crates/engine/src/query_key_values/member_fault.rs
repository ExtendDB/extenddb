// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The value fault a failed `Query` or `Scan` read answers, chosen by member.

use extenddb_core::error::{DynamoDbError, INVALID_START_KEY};
use extenddb_core::map_order::hash_map_order;
use extenddb_core::types::read_request;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use super::{first_fault, unreadable};

/// A fault in one value: one the service cannot read as one type, or one the
/// deserializer raises (an empty set, for one).
enum Kind {
    Unreadable,
    Value,
}

/// The value fault a failed read of `T` answers, chosen by member as the
/// service does. Measured 2026-12-31 on Query and Scan, each body twice, with
/// a null, `{"S": null}`, `{"X": "1"}`, an empty `NS` or a duplicate `SS` in
/// two members, in both written orders:
///
/// 1. a fault in `QueryFilter` or `ScanFilter`;
/// 2. an `ExclusiveStartKey` that holds a value the service cannot read;
/// 3. a value fault in `ExpressionAttributeValues` or `KeyConditions`;
/// 4. a value fault in `ExclusiveStartKey`;
/// 5. a `KeyConditions` that holds a value the service cannot read.
///
/// One pair differs: a value fault in `ExpressionAttributeValues` is the
/// answer ahead of a value fault in a filter, in both written orders.
///
/// A member that holds a value the service cannot read takes that rank, and
/// the text is that of its first fault in [`hash_map_order`]. Measured
/// 2026-12-31 on maps of 2 to 13 keys in `KeyConditions`,
/// `ExclusiveStartKey`, `QueryFilter` and `ScanFilter`, a null beside an
/// empty `NS`, each body twice: 120 of 120 bodies. Between two value faults
/// in one member the service named either one from one send to the next.
///
/// A value the service cannot read in `ExpressionAttributeValues` is left to
/// the request-time checks (see [`super::unreadable_value_checks`]). `None`
/// when no member holds a fault the read of `T` sees.
pub(crate) fn member_fault<T: DeserializeOwned>(body: &Value) -> Option<DynamoDbError> {
    let filter = ["QueryFilter", "ScanFilter"]
        .into_iter()
        .find_map(|name| first_member_fault::<T>(body, name));
    let start_key = first_member_fault::<T>(body, "ExclusiveStartKey");
    // Only value faults: an unreadable value there is skipped.
    let values = first_member_fault::<T>(body, "ExpressionAttributeValues");
    if values.is_some() && matches!(filter, Some((Kind::Value, _))) {
        return values.map(|(_, err)| err);
    }
    let values = values.or_else(|| first_member_fault::<T>(body, "KeyConditions"));
    let (start_key_unreadable, start_key_value) = split(start_key);
    let (values_unreadable, values_value) = split(values);
    filter
        .map(|(_, err)| err)
        .or(start_key_unreadable)
        .or(values_value)
        .or(start_key_value)
        .or(values_unreadable)
}

/// The error of `fault`, on the side its kind gives.
fn split(fault: Option<(Kind, DynamoDbError)>) -> (Option<DynamoDbError>, Option<DynamoDbError>) {
    match fault {
        Some((Kind::Unreadable, err)) => (Some(err), None),
        Some((Kind::Value, err)) => (None, Some(err)),
        None => (None, None),
    }
}

/// The first fault of member `name` in [`hash_map_order`], and its error.
/// The kind is [`Kind::Unreadable`] when any value of the member is one the
/// service cannot read.
fn first_member_fault<T: DeserializeOwned>(
    body: &Value,
    name: &str,
) -> Option<(Kind, DynamoDbError)> {
    let member = body.get(name)?.as_object()?;
    let lists = !matches!(name, "ExpressionAttributeValues" | "ExclusiveStartKey");
    let mut first = None;
    let mut any_unreadable = false;
    for (key, entry) in hash_map_order(member) {
        let items = match entry.get("AttributeValueList") {
            Some(Value::Array(items)) if lists => items.as_slice(),
            _ if lists => &[],
            _ => std::slice::from_ref(entry),
        };
        if items.is_empty() {
            continue;
        }
        // One body per entry; each value is put in its slot in turn.
        let slot = if lists {
            condition_of(entry)
        } else {
            Value::Null
        };
        let mut one = solo(name, Map::from_iter([(key.clone(), slot)]));
        for value in items {
            let slot = &mut one[name][key.as_str()];
            if lists {
                slot["AttributeValueList"] = Value::Array(vec![value.clone()]);
            } else {
                *slot = value.clone();
            }
            // A member the read of `T` does not know, or a value with no fault.
            let Err(err) = read_request(|| T::deserialize(&one)) else {
                continue;
            };
            if unreadable(value) {
                let start_key = name == "ExclusiveStartKey";
                let Some(fault) = first_fault(value, start_key.then_some(key.as_str()), true)
                else {
                    continue;
                };
                if name == "ExpressionAttributeValues" {
                    continue;
                }
                any_unreadable = true;
                first.get_or_insert_with(|| {
                    let reason = fault.reason();
                    DynamoDbError::ValidationException(if start_key {
                        format!("{INVALID_START_KEY}: {reason}")
                    } else {
                        reason
                    })
                });
            } else if first.is_none() {
                first = Some(crate::deserialize_error(err));
            }
            if any_unreadable || (first.is_some() && name == "ExpressionAttributeValues") {
                break;
            }
        }
        if first.is_some() && (any_unreadable || name == "ExpressionAttributeValues") {
            break;
        }
    }
    let kind = if any_unreadable {
        Kind::Unreadable
    } else {
        Kind::Value
    };
    first.map(|err| (kind, err))
}

/// `entry` with an empty list in place of its values. A string
/// `ComparisonOperator` is replaced by an empty one and other members are
/// left out, so that the copy costs the size of the operator, made once per
/// entry: the read checks only their JSON types.
fn condition_of(entry: &Value) -> Value {
    let Some(entry) = entry.as_object() else {
        return entry.clone();
    };
    let one = entry
        .iter()
        .filter_map(|(field, value)| match (field.as_str(), value) {
            ("AttributeValueList", _) => Some((field.clone(), Value::Array(Vec::new()))),
            ("ComparisonOperator", Value::String(_)) => Some((field.clone(), Value::from(""))),
            ("ComparisonOperator", _) => Some((field.clone(), value.clone())),
            _ => None,
        });
    Value::Object(one.collect())
}

/// A body of `member` alone, beside a table name that reads.
fn solo(name: &str, member: Map<String, Value>) -> Value {
    Value::Object(Map::from_iter([
        ("TableName".to_owned(), Value::from("table")),
        (name.to_owned(), Value::Object(member)),
    ]))
}
