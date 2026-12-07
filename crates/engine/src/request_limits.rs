// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Count limits of the batch and transaction operations, the length limit of a
//! `ClientRequestToken`, and the `ValidationException` each limit returns.
//!
//! The handlers check these limits on the parsed request. The server checks
//! them on the raw request body before authorization, through
//! [`check_request_item_counts`], because `DynamoDB` returns these errors before
//! it evaluates any policy: an empty or 101-item transaction, an empty
//! `RequestItems`, a table with no keys or requests, a 26-request
//! `BatchWriteItem` and a 101-key `BatchGetItem` each return
//! `ValidationException` to a principal with no permissions (measured
//! 2026-10-21). Checking first also bounds the work authorization does per
//! request: at most 100 tables and 100 keys for `BatchGetItem`, 25 tables and
//! 25 requests for `BatchWriteItem`, and 100 items for a transaction, instead of
//! a number set by the body size. Authorization walks every sub-operation of a
//! `TransactWriteItems` item before the handler's one-operation rule rejects an
//! item with several, so a transaction reads at most 400 tables (100 items, four
//! sub-operations each) and evaluates at most 400 targets. Both paths run
//! [`check_batch_get_tables`], [`check_batch_counts`] and
//! [`check_transact_count`], so they apply the checks in one order and return
//! the same text. So a `BatchGetItem` table value with no `Keys` is refused
//! before authorization too, and the service names it in the same refusal as
//! the count faults of the request (measured 2026-12-07).

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::BatchGetItemInput;
use serde::Deserialize;
use serde::de::IgnoredAny;
use serde_json::Value;

use crate::query_key_values::reads_as_boolean;

/// Maximum number of keys across all tables in one `BatchGetItem` request,
/// and the maximum number of tables in its `RequestItems`.
pub(crate) const MAX_BATCH_GET_KEYS: usize = 100;
/// Maximum number of write requests across all tables in one `BatchWriteItem`,
/// and the maximum number of tables in its `RequestItems`.
pub(crate) const MAX_BATCH_WRITE_ITEMS: usize = 25;
/// Maximum number of items in one `TransactGetItems` or `TransactWriteItems`.
pub(crate) const MAX_TRANSACT_ITEMS: usize = 100;
/// The most failed constraints one refusal lists; its count then says 10 too
/// (measured 2026-11-02).
pub(crate) const MAX_PARTS: usize = 10;

/// The service's refusal of the failed constraints `parts`, which is not
/// empty: "1 validation error detected: <part>" for one and "N validation
/// errors detected: <part>; <part>" for more, with the first [`MAX_PARTS`].
pub(crate) fn validation_refusal(mut parts: Vec<String>) -> DynamoDbError {
    parts.truncate(MAX_PARTS);
    DynamoDbError::ValidationException(match parts.as_slice() {
        [part] => format!("1 validation error detected: {part}"),
        parts => format!(
            "{} validation errors detected: {}",
            parts.len(),
            parts.join("; ")
        ),
    })
}

/// The longest `ClientRequestToken`, in code points.
pub(crate) const MAX_CLIENT_REQUEST_TOKEN: usize = 36;

/// The constraint an empty string or list fails.
pub(crate) const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";

/// The constraint a member the request does not carry fails.
pub(crate) const NOT_NULL: &str = "Member must not be null";

/// The constraint a value of 1 to `max` code points fails, if any. The
/// `TransactWriteItems` token check and the PartiQL request checks share it.
pub(crate) fn length_constraint(value: &str, max: usize) -> Option<String> {
    let length = value.chars().count();
    if length == 0 {
        Some(AT_LEAST_ONE.to_owned())
    } else if length > max {
        Some(format!(
            "Member must have length less than or equal to {max}"
        ))
    } else {
        None
    }
}

/// Check the item count of a transaction. `member` is `TransactGetItem` or
/// `TransactWriteItem`. Over the limit, the message lists the member name once
/// per item; the service lists each item's full serialization instead, so the
/// count matches and the item text does not.
///
/// # Errors
///
/// `ValidationException` when `count` is 0 or above [`MAX_TRANSACT_ITEMS`].
pub(crate) fn check_transact_count(count: usize, member: &str) -> Result<(), DynamoDbError> {
    if count == 0 {
        return Err(DynamoDbError::ValidationException(
            "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned(),
        ));
    }
    if count > MAX_TRANSACT_ITEMS {
        let items = vec![member; count].join(", ");
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '[{items}]' at 'transactItems' failed to satisfy constraint: Member must have length less than or equal to 100"
        )));
    }
    Ok(())
}

/// The request map of a `BatchWriteItem` as a validation message quotes it:
/// each table in name order, with each request printed as its type name. The
/// service quotes every table in an order of its own and prints each request
/// with its fields, or as object hashes on some sends (measured 2026-11-25
/// and 2026-12-02), so the tables and the count of requests match and the
/// text of each request does not.
fn quoted_map(tables: &[(&str, Option<usize>)]) -> String {
    let mut tables = tables.to_vec();
    tables.sort_unstable_by_key(|&(table_name, _)| table_name);
    let map = tables
        .iter()
        .map(|(t, n)| format!("{t}=[{}]", vec!["WriteRequest"; n.unwrap_or(0)].join(", ")))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{{{map}}}")
}

/// The constraint of a `BatchWriteItem` table with no request or more than
/// 25, in the service's text (measured 2026-10-21 and 2026-12-02).
const MAP_VALUE: &str = "Map value must satisfy constraint: [Member must have length less than or equal to 25, Member must have length greater than or equal to 1]";

/// The refusal of a `BatchWriteItem` whose `tables` fail `constraints`, one
/// clause at `requestItems` for each, which quotes the whole request map
/// (measured 2026-11-25 and 2026-12-02).
fn quoted_refusal(tables: &[(&str, Option<usize>)], constraints: &[&str]) -> DynamoDbError {
    let map = quoted_map(tables);
    validation_refusal(
        constraints
            .iter()
            .map(|c| format!("Value '{map}' at 'requestItems' failed to satisfy constraint: {c}"))
            .collect(),
    )
}

/// Check the table and item counts of a `BatchGetItem` or `BatchWriteItem`.
///
/// `tables` lists each entry of `RequestItems` with its key count
/// (`BatchGetItem`) or write-request count (`BatchWriteItem`), or `None` when
/// the entry is not the expected shape; the handler's deserialization rejects
/// such an entry, so it counts towards the number of tables only. The checks
/// run in this order: an empty `RequestItems`, then too many tables and the
/// tables with too many items or none, in one refusal, then too many items in
/// total.
///
/// # Errors
///
/// `ValidationException` for the first check that fails.
pub(crate) fn check_batch_counts(
    operation: &str,
    tables: &[(&str, Option<usize>)],
) -> Result<(), DynamoDbError> {
    let get = operation == "BatchGetItem";
    let limit = if get {
        MAX_BATCH_GET_KEYS
    } else {
        MAX_BATCH_WRITE_ITEMS
    };

    if tables.is_empty() {
        return Err(DynamoDbError::ValidationException(if get {
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned()
        } else {
            "The requestItems parameter is required for BatchWriteItem".to_owned()
        }));
    }

    // The service names the table count first when it is over the limit,
    // then the tables with too many items or none, before it counts the
    // total.
    let too_many = format!("Member must have length less than or equal to {limit}");
    let outside = |count: Option<usize>| count.filter(|&n| n == 0 || n > limit);
    let over = tables.len() > limit;
    if get {
        // It names each such `BatchGetItem` table, at most `MAX_PARTS`
        // clauses in all, and counts only the clauses it lists. It listed
        // the tables in a different order from one send to the next
        // (measured 2026-11-20). The cap also bounds the clauses this
        // formats for a request of many tables.
        let failed: Vec<String> = over
            .then(|| format!("Value at 'RequestItems' failed to satisfy constraint: {too_many}"))
            .into_iter()
            .chain(tables.iter().filter_map(|&(t, count)| {
                let bound = if outside(count)? == 0 {
                    AT_LEAST_ONE
                } else {
                    &too_many
                };
                Some(format!(
                    "Value at 'RequestItems.{t}.member.Keys' failed to satisfy constraint: {bound}"
                ))
            }))
            .take(MAX_PARTS)
            .collect();
        if !failed.is_empty() {
            return Err(validation_refusal(failed));
        }
    } else {
        // It gives a `BatchWriteItem` one clause for all such tables.
        let faulty = tables.iter().any(|&(_, count)| outside(count).is_some());
        let failed: Vec<&str> = [(over, too_many.as_str()), (faulty, MAP_VALUE)]
            .into_iter()
            .filter_map(|(fails, constraint)| fails.then_some(constraint))
            .collect();
        if !failed.is_empty() {
            return Err(quoted_refusal(tables, &failed));
        }
    }

    let total: usize = tables.iter().filter_map(|(_, n)| *n).sum();
    if total > limit {
        return Err(DynamoDbError::ValidationException(format!(
            "Too many items requested for the {operation} call"
        )));
    }
    Ok(())
}

/// Check a parsed `BatchGetItem` with [`check_batch_get_tables`].
///
/// # Errors
///
/// `ValidationException` for the first check that fails.
pub(crate) fn check_batch_get(input: &BatchGetItemInput) -> Result<(), DynamoDbError> {
    let tables: Vec<(&str, Option<usize>)> = input
        .request_items
        .iter()
        .map(|(table, ka)| (table.as_str(), ka.keys.as_ref().map(Vec::len)))
        .collect();
    let missing: Vec<&str> = tables
        .iter()
        .filter_map(|&(table, keys)| keys.is_none().then_some(table))
        .collect();
    check_batch_get_tables(&tables, &missing)
}

/// Check the `tables` of a `BatchGetItem`, as [`check_batch_counts`] takes
/// them, of which the tables `missing` have a value with no `Keys` or a null
/// one. With no such table, this is [`check_batch_counts`].
///
/// With one, the service names each fault of the request in one refusal, at
/// the member paths of its model: the table count when it is over the limit,
/// then each table with no `Keys`, with no key or with more than 100 keys. It
/// does not count the keys in all, and it quotes the value of a count fault
/// (measured 2026-12-07). It gave the same names the same order on each
/// send, and that order was not always the name order (measured 2026-11-25,
/// 2026-12-02 and 2026-12-07). This check lists the tables in name order, at
/// most [`MAX_PARTS`] clauses. It quotes a key list as `Key` for each key and
/// the request map as each table name with `KeysAndAttributes`, where the
/// service prints its own objects.
///
/// # Errors
///
/// `ValidationException` for the first check that fails.
fn check_batch_get_tables(
    tables: &[(&str, Option<usize>)],
    missing: &[&str],
) -> Result<(), DynamoDbError> {
    if missing.is_empty() {
        return check_batch_counts("BatchGetItem", tables);
    }
    let mut sorted = tables.to_vec();
    sorted.sort_unstable_by_key(|&(table, _)| table);
    let mut missing = missing.to_vec();
    missing.sort_unstable();
    let at_most = format!("Member must have length less than or equal to {MAX_BATCH_GET_KEYS}");
    let map = (tables.len() > MAX_BATCH_GET_KEYS).then(|| {
        let map: Vec<String> = sorted
            .iter()
            .map(|(table, _)| format!("{table}=KeysAndAttributes"))
            .collect();
        format!(
            "Value '{{{}}}' at 'requestItems' failed to satisfy constraint: {at_most}",
            map.join(", ")
        )
    });
    let clauses = sorted.iter().filter_map(|&(table, keys)| {
        let (value, constraint) = if missing.binary_search(&table).is_ok() {
            ("null".to_owned(), NOT_NULL)
        } else {
            match keys? {
                0 => ("'[]'".to_owned(), AT_LEAST_ONE),
                n if n > MAX_BATCH_GET_KEYS => {
                    (format!("'[{}]'", vec!["Key"; n].join(", ")), at_most.as_str())
                }
                _ => return None,
            }
        };
        Some(format!(
            "Value {value} at 'requestItems.{table}.member.keys' failed to satisfy constraint: {constraint}"
        ))
    });
    Err(validation_refusal(
        map.into_iter().chain(clauses).take(MAX_PARTS).collect(),
    ))
}

/// Refuse a batch or transaction request whose counts fall outside the
/// operation's limits, or a `BatchGetItem` table value with no `Keys`,
/// reading them from the raw request body.
///
/// Runs [`check_batch_get_tables`] for a `BatchGetItem`,
/// [`check_batch_counts`] for a `BatchWriteItem` and [`check_transact_count`]
/// for a transaction, the checks the handlers run on the parsed request.
/// [`check_batch_get_tables`] names each table value with no `Keys` or a null
/// one in the same refusal as the count faults. A body whose top-level
/// container is missing or not the expected type is left to the handler,
/// which rejects it when it parses the request. A batch that these checks
/// refuse and that holds a value of another JSON type gets a
/// `SerializationException` instead, as `type_fault` says. Any other
/// operation passes.
///
/// # Errors
///
/// Returns the `ValidationException` the operation's handler returns for the
/// same request, or the `SerializationException` of `type_fault`.
pub fn check_request_item_counts(operation: &str, body: &Value) -> Result<(), DynamoDbError> {
    match operation {
        "TransactGetItems" | "TransactWriteItems" => {
            let member = if operation == "TransactGetItems" {
                "TransactGetItem"
            } else {
                "TransactWriteItem"
            };
            if let Some(items) = body.get("TransactItems").and_then(Value::as_array) {
                check_transact_count(items.len(), member)?;
            }
        }
        "BatchGetItem" | "BatchWriteItem" => {
            if let Some(map) = body.get("RequestItems").and_then(Value::as_object) {
                let tables: Vec<(&str, Option<usize>)> = map
                    .iter()
                    .map(|(table_name, entry)| {
                        let items = if operation == "BatchGetItem" {
                            entry.get("Keys")
                        } else {
                            Some(entry)
                        };
                        (
                            table_name.as_str(),
                            items.and_then(Value::as_array).map(Vec::len),
                        )
                    })
                    .collect();
                let checked = if operation == "BatchGetItem" {
                    // The table values with no `Keys` or a null one.
                    let missing: Vec<&str> = map
                        .iter()
                        .filter(|(_, entry)| {
                            entry
                                .as_object()
                                .is_some_and(|e| e.get("Keys").is_none_or(Value::is_null))
                        })
                        .map(|(table_name, _)| table_name.as_str())
                        .collect();
                    check_batch_get_tables(&tables, &missing)
                } else {
                    check_batch_counts(operation, &tables)
                };
                checked.map_err(|count| type_fault(operation, body).unwrap_or(count))?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// The JSON a member of a batch request takes, for [`other_type`].
enum Member {
    /// A string.
    Text,
    /// A boolean.
    Flag,
    /// An array of the inner member.
    List(&'static Member),
    /// An object whose every value is the inner member.
    Map(&'static Member),
    /// An object with these members. Any other member is not read.
    Struct(&'static [(&'static str, Member)]),
}

static ATTRIBUTE_VALUE: Member = Member::Struct(&[
    ("S", Member::Text),
    ("N", Member::Text),
    ("B", Member::Text),
    ("SS", Member::List(&Member::Text)),
    ("NS", Member::List(&Member::Text)),
    ("BS", Member::List(&Member::Text)),
    ("M", Member::Map(&ATTRIBUTE_VALUE)),
    ("L", Member::List(&ATTRIBUTE_VALUE)),
    ("NULL", Member::Flag),
    ("BOOL", Member::Flag),
]);

static BATCH_GET: Member = Member::Struct(&[
    (
        "RequestItems",
        Member::Map(&Member::Struct(&[
            ("Keys", Member::List(&Member::Map(&ATTRIBUTE_VALUE))),
            ("ConsistentRead", Member::Flag),
            ("ProjectionExpression", Member::Text),
            ("ExpressionAttributeNames", Member::Map(&Member::Text)),
            ("AttributesToGet", Member::List(&Member::Text)),
        ])),
    ),
    ("ReturnConsumedCapacity", Member::Text),
]);

static BATCH_WRITE: Member = Member::Struct(&[
    (
        "RequestItems",
        Member::Map(&Member::List(&Member::Struct(&[
            (
                "PutRequest",
                Member::Struct(&[("Item", Member::Map(&ATTRIBUTE_VALUE))]),
            ),
            (
                "DeleteRequest",
                Member::Struct(&[("Key", Member::Map(&ATTRIBUTE_VALUE))]),
            ),
        ]))),
    ),
    ("ReturnConsumedCapacity", Member::Text),
    ("ReturnItemCollectionMetrics", Member::Text),
]);

/// serde's error for the first value in `value` of another JSON type than
/// `member`. A null is an absent member, and a string that
/// [`reads_as_boolean`] is a boolean.
fn other_type(value: &Value, member: &Member) -> Option<serde_json::Error> {
    match (member, value) {
        (_, Value::Null) | (Member::Text, Value::String(_)) | (Member::Flag, Value::Bool(_)) => {
            None
        }
        (Member::Flag, Value::String(text)) if reads_as_boolean(text) => None,
        (Member::List(inner), Value::Array(values)) => {
            values.iter().find_map(|v| other_type(v, inner))
        }
        (Member::Map(inner), Value::Object(entries)) => {
            entries.values().find_map(|v| other_type(v, inner))
        }
        (Member::Struct(members), Value::Object(entries)) => members
            .iter()
            .find_map(|(name, inner)| other_type(entries.get(*name)?, inner)),
        (Member::Text, _) => String::deserialize(value).err(),
        (Member::Flag, _) => bool::deserialize(value).err(),
        (Member::List(_), _) => Vec::<IgnoredAny>::deserialize(value).err(),
        (Member::Map(_) | Member::Struct(_), _) => {
            HashMap::<String, IgnoredAny>::deserialize(value).err()
        }
    }
}

/// The `SerializationException` for a batch body that holds a value of
/// another JSON type than its member's, in any table. The service answers
/// that ahead of the counts, whatever faults the other tables hold (measured
/// 2026-11-20, 2026-11-21 and 2026-12-02). It reads a null as an absent
/// member, a string where a boolean goes as a boolean when
/// [`reads_as_boolean`] says so, and no member that the request does not
/// name. Each of these keeps the count clause: measured 2026-11-20,
/// 2026-11-21 and 2026-12-02, and 2026-11-25 for `"TRUE"`, `"True"`, `"1"`,
/// `"yes"`, `"FALSE"` and `"0"`.
fn type_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    let request = if operation == "BatchGetItem" {
        &BATCH_GET
    } else {
        &BATCH_WRITE
    };
    match crate::deserialize_error(other_type(body, request)?) {
        fault @ DynamoDbError::SerializationException(_) => Some(fault),
        _ => None,
    }
}

#[cfg(test)]
#[path = "request_limits_tests.rs"]
mod tests;
