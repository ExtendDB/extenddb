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
//! [`check_batch_counts`] and
//! [`check_transact_count`], so they apply the count checks in one order and
//! return the same count refusal. Only the `BatchGetItem` handler refuses a
//! table value with no `Keys` ([`check_batch_get`]), so that refusal comes
//! after authorization.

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
/// the entry is not the expected shape or has no `Keys` list; the handler
/// rejects such an entry, so it counts towards the number of tables only.
/// The checks run in this order: an empty `RequestItems`, then too many
/// tables and the tables with too many items or none, in one refusal, then
/// too many items in total.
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

/// Check a parsed `BatchGetItem`: [`check_batch_counts`], then each table
/// value with no `Keys` or a null one. The service names each such table in
/// one refusal. It gave the same names the same order on each send, and that
/// order was neither the name order nor the order of the request (measured
/// 2026-11-25 and 2026-12-02). This check lists them in name order, at most
/// [`MAX_PARTS`] of them.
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
    check_batch_counts("BatchGetItem", &tables)?;
    let mut missing: Vec<&str> = tables
        .iter()
        .filter_map(|&(table, keys)| keys.is_none().then_some(table))
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    missing.sort_unstable();
    Err(validation_refusal(
        missing
            .iter()
            .map(|t| {
                format!(
                    "Value null at 'requestItems.{t}.member.keys' failed to satisfy constraint: {NOT_NULL}"
                )
            })
            .collect(),
    ))
}

/// Refuse a batch or transaction request whose counts fall outside the
/// operation's limits, reading the counts from the raw request body.
///
/// Runs [`check_batch_counts`] or [`check_transact_count`], the checks the
/// handlers run on the parsed request. A body whose top-level container is
/// missing or not the expected type is left to the handler, which rejects it
/// when it parses the request. A batch outside its counts that holds a value
/// of another JSON type gets a `SerializationException` instead, as
/// `type_fault` says. Any other operation passes.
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
                check_batch_counts(operation, &tables)
                    .map_err(|count| type_fault(operation, body).unwrap_or(count))?;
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
mod tests {
    use super::*;
    use serde_json::json;

    fn message(result: Result<(), DynamoDbError>) -> String {
        match result {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    fn transact(op: &str, n: usize) -> Value {
        let entry = if op == "TransactGetItems" {
            json!({"Get": {"TableName": "t", "Key": {"pk": {"S": "a"}}}})
        } else {
            json!({"ConditionCheck": {"TableName": "t", "Key": {"pk": {"S": "a"}},
                   "ConditionExpression": "attribute_exists(pk)"}})
        };
        json!({ "TransactItems": vec![entry; n] })
    }

    fn bgi(tables: &[(&str, usize)]) -> Value {
        let key = json!({"pk": {"S": "a"}});
        let map: serde_json::Map<String, Value> = tables
            .iter()
            .map(|(t, n)| ((*t).to_owned(), json!({"Keys": vec![key.clone(); *n]})))
            .collect();
        json!({ "RequestItems": map })
    }

    fn bwi(tables: &[(&str, usize)]) -> Value {
        let put = json!({"PutRequest": {"Item": {"pk": {"S": "a"}}}});
        let map: serde_json::Map<String, Value> = tables
            .iter()
            .map(|(t, n)| ((*t).to_owned(), json!(vec![put.clone(); *n])))
            .collect();
        json!({ "RequestItems": map })
    }

    fn names(n: usize) -> Vec<String> {
        (0..n).map(|i| format!("t{i:03}")).collect()
    }

    #[test]
    fn transactions_outside_the_limits_fail() {
        for (op, member) in [
            ("TransactGetItems", "TransactGetItem"),
            ("TransactWriteItems", "TransactWriteItem"),
        ] {
            assert!(check_request_item_counts(op, &transact(op, 1)).is_ok());
            assert!(check_request_item_counts(op, &transact(op, 100)).is_ok());
            let m = message(check_request_item_counts(op, &transact(op, 101)));
            assert!(m.starts_with(&format!("1 validation error detected: Value '[{member}, ")));
            assert!(m.ends_with("Member must have length less than or equal to 100"));
            assert_eq!(m.matches(member).count(), 101);
            assert_eq!(
                message(check_request_item_counts(op, &transact(op, 0))),
                "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
            );
        }
    }

    #[test]
    fn batch_get_limits_in_order() {
        assert!(check_request_item_counts("BatchGetItem", &bgi(&[("a", 100)])).is_ok());
        assert_eq!(
            message(check_request_item_counts("BatchGetItem", &bgi(&[]))),
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
        );
        // 101 tables of one key each: the table count is reported, not the total.
        let many = names(101);
        let tables: Vec<(&str, usize)> = many.iter().map(|t| (t.as_str(), 1)).collect();
        assert_eq!(
            message(check_request_item_counts("BatchGetItem", &bgi(&tables))),
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to 100"
        );
        assert_eq!(
            message(check_request_item_counts(
                "BatchGetItem",
                &bgi(&[("a", 60), ("b", 41)])
            )),
            "Too many items requested for the BatchGetItem call"
        );
    }

    #[test]
    fn batch_write_limits_in_order() {
        assert!(check_request_item_counts("BatchWriteItem", &bwi(&[("a", 25)])).is_ok());
        assert_eq!(
            message(check_request_item_counts("BatchWriteItem", &bwi(&[]))),
            "The requestItems parameter is required for BatchWriteItem"
        );
        assert_eq!(
            message(check_request_item_counts(
                "BatchWriteItem",
                &bwi(&[("a", 13), ("b", 13)])
            )),
            "Too many items requested for the BatchWriteItem call"
        );
    }

    #[test]
    fn batch_count_refusals_name_each_path() {
        // The service's answers to these requests: BatchGetItem measured
        // 2026-11-20, and 2026-10-21 for the last two; BatchWriteItem, which
        // quotes the request map in each clause, 2026-11-25 and 2026-12-02.
        const LE25: &str = "Member must have length less than or equal to 25";
        const LE100: &str = "less than or equal to 100";
        const GE1: &str = "greater than or equal to 1";
        let at = |path: &str, bound: &str| {
            format!(
                "Value at '{path}' failed to satisfy constraint: Member must have length {bound}"
            )
        };
        let g = |t: &str, bound: &str| at(&format!("RequestItems.{t}.member.Keys"), bound);
        let one = |c: String| format!("1 validation error detected: {c}");
        let two = |a: String, b: String| format!("2 validation errors detected: {a}; {b}");
        let many = names(101);
        let first = |n: usize, count: usize| -> Vec<(&str, usize)> {
            many[..n].iter().map(|t| (t.as_str(), count)).collect()
        };
        let ten = |clause: &dyn Fn(&str) -> String| {
            let clauses: Vec<String> = many[..10].iter().map(|t| clause(t)).collect();
            format!("10 validation errors detected: {}", clauses.join("; "))
        };
        // `n` tables of one item, except none in `empty` and `big.1` at `big.0`.
        let mix = |n: usize, empty: std::ops::Range<usize>, big: Option<(usize, usize)>| {
            let mut tables = first(n, 1);
            tables[empty].iter_mut().for_each(|t| t.1 = 0);
            if let Some((i, count)) = big {
                tables[i].1 = count;
            }
            tables
        };
        let gap = |n: usize, empty: std::ops::Range<usize>| mix(n, empty, None);
        // The table count clause, then `tables`.
        let over = |tables: &[String]| {
            let clauses = [&[at("RequestItems", LE100)][..], tables].concat();
            format!(
                "{} validation errors detected: {}",
                clauses.len(),
                clauses.join("; ")
            )
        };
        // The table count clause, then `clause` of each table from t001 to t009.
        // Past 9 failed tables, the service named another 9 on each send, so
        // the rows with 10 failed tables expect the first 9 in name order.
        let nine = |bound: &str| {
            let tables: Vec<String> = many[1..10].iter().map(|t| g(t, bound)).collect();
            over(&tables)
        };
        // A `BatchWriteItem` of `tables`, refused in one clause for each of
        // `constraints`, each quoting the request map.
        let bw = |tables: &[(&str, usize)], constraints: &[&str]| {
            let map: Vec<String> = tables
                .iter()
                .map(|(t, n)| format!("{t}=[{}]", vec!["WriteRequest"; *n].join(", ")))
                .collect();
            let clauses: Vec<String> = constraints
                .iter()
                .map(|c| {
                    let map = map.join(", ");
                    format!("Value '{{{map}}}' at 'requestItems' failed to satisfy constraint: {c}")
                })
                .collect();
            let errors = if clauses.len() > 1 { "errors" } else { "error" };
            let refusal = format!(
                "{} validation {errors} detected: {}",
                clauses.len(),
                clauses.join("; ")
            );
            ("BatchWriteItem", bwi(tables), refusal)
        };
        let both = [LE25, MAP_VALUE];
        let bg = "BatchGetItem";
        let cases = [
            bw(&[("t.2", 26)], &[MAP_VALUE]),
            bw(&[("a", 26), ("b", 26)], &[MAP_VALUE]),
            bw(&[("a", 1), ("b", 26)], &[MAP_VALUE]),
            bw(&first(11, 26), &[MAP_VALUE]),
            bw(&first(26, 1), &[LE25]),
            bw(&[("a", 1), ("b", 0)], &[MAP_VALUE]),
            bw(&[("a", 26), ("b", 0)], &[MAP_VALUE]),
            bw(&[("a", 20), ("b", 10), ("c", 0)], &[MAP_VALUE]),
            bw(&first(11, 0), &[MAP_VALUE]),
            bw(&gap(26, 13..14), &both),
            bw(&gap(30, 13..14), &both),
            bw(&gap(26, 1..10), &both),
            bw(&gap(26, 1..11), &both),
            bw(&mix(26, 5..6, Some((9, 26))), &both),
            (
                bg,
                bgi(&[("a", 101), ("b", 101)]),
                two(g("a", LE100), g("b", LE100)),
            ),
            (bg, bgi(&first(11, 101)), ten(&|t| g(t, LE100))),
            (
                bg,
                bgi(&[("a", 101), ("b", 0)]),
                two(g("a", LE100), g("b", GE1)),
            ),
            (bg, bgi(&[("a", 60), ("b", 41), ("c", 0)]), one(g("c", GE1))),
            (bg, bgi(&gap(101, 50..51)), over(&[g("t050", GE1)])),
            (bg, bgi(&gap(101, 1..10)), nine(GE1)),
            (bg, bgi(&gap(101, 1..11)), nine(GE1)),
            (
                bg,
                bgi(&mix(101, 5..6, Some((9, 101)))),
                over(&[g("t005", GE1), g("t009", LE100)]),
            ),
            (bg, bgi(&[("a", 101)]), one(g("a", LE100))),
            (bg, bgi(&[("a", 1), ("b", 0)]), one(g("b", GE1))),
        ];
        let failed: Vec<String> = cases
            .into_iter()
            .enumerate()
            .filter_map(|(row, (op, body, expected))| {
                let got = message(check_request_item_counts(op, &body));
                (got != expected).then(|| format!("row {row}: {got}"))
            })
            .collect();
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        // The quoted map lists the tables in name order, whatever order they
        // come in.
        let (_, _, expected) = bw(&[("a", 1), ("b", 26)], &[MAP_VALUE]);
        let got = check_batch_counts("BatchWriteItem", &[("b", Some(26)), ("a", Some(1))]);
        assert_eq!(message(got), expected);
    }

    #[test]
    fn malformed_entries_in_order() {
        // Measured 2026-11-20 and 2026-11-21, 2026-11-25 for rows 17 and 18,
        // and 2026-12-02 for rows 4, 13, 15 and 17 to 37. Rows 0 to 3, 6, 7, 20
        // and 21 to 36 have the service's error type. Rows 4, 13 to 15 and 37
        // have its text outside the quoted map. Rows 8 to 10 and 16 to 19 pin
        // this server's answer, which has the service's type only. Rows 5, 11
        // and 12 are within the counts, where the check passes. Rows 22 to 31
        // hold a fault that a typed parse stops at in an earlier table and a
        // value of another type in a later one, then the two in the other order.
        let many = names(101);
        // `n` tables of one item each, with the value of `odd` at its indexes.
        let body = |op: &str, n: usize, odd: &[(usize, Value)]| {
            let tables: Vec<(&str, usize)> = many[..n].iter().map(|t| (t.as_str(), 1)).collect();
            let mut body = if op == "BatchGetItem" {
                bgi(&tables)
            } else {
                bwi(&tables)
            };
            for (i, value) in odd {
                body["RequestItems"][many[*i].as_str()] = value.clone();
            }
            body
        };
        let count = |limit: usize| {
            format!(
                "Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to {limit}"
            )
        };
        let one = |c: String| format!("1 validation error detected: {c}");
        // The `BatchWriteItem` table count clause, which quotes the 26 tables.
        let map: Vec<String> = many[..26]
            .iter()
            .map(|t| format!("{t}=[WriteRequest]"))
            .collect();
        let quoted = || {
            one(format!(
                "Value '{{{}}}' at 'requestItems' failed to satisfy constraint: Member must have length less than or equal to 25",
                map.join(", ")
            ))
        };
        // A write list of one put whose attribute `x` is `v`.
        let put_x = |v: Value| json!([{"PutRequest": {"Item": {"pk": {"S": "a"}, "x": v}}}]);
        // A get of one key with the `ConsistentRead` string `v`.
        let read = |v: &str| json!({"Keys": [{"pk": {"S": "a"}}], "ConsistentRead": v});
        // Faults that a typed parse stops at, and a value of another type.
        let null_keys = || json!({"Keys": null});
        let null_s = || put_x(json!({"S": null}));
        let bool_text = || put_x(json!({"BOOL": "true"}));
        let empty_value = || put_x(json!({}));
        let num = || json!(1);
        let ser = || "SerializationException".to_owned();
        let ok = || "Ok".to_owned();
        let (bw, bg) = ("BatchWriteItem", "BatchGetItem");
        let cases = [
            (bw, 26, vec![(5, json!(1))], ser()),
            (bw, 26, vec![(5, json!(1)), (9, json!([]))], ser()),
            (bw, 26, vec![(5, json!({}))], ser()),
            (bw, 26, vec![(5, json!([1]))], ser()),
            (bw, 26, vec![(5, json!([{}]))], quoted()),
            (bw, 2, vec![(1, json!(1))], ok()),
            (bg, 101, vec![(5, json!(1))], ser()),
            (bg, 101, vec![(5, json!({"Keys": 1}))], ser()),
            (bg, 101, vec![(5, json!({}))], one(count(100))),
            (bg, 101, vec![(5, json!({"Keys": null}))], one(count(100))),
            (
                bg,
                101,
                vec![(5, json!({})), (9, json!({"Keys": []}))],
                format!(
                    "2 validation errors detected: {}; Value at 'RequestItems.t009.member.Keys' failed to satisfy constraint: Member must have length greater than or equal to 1",
                    count(100)
                ),
            ),
            (bg, 2, vec![(1, json!({}))], ok()),
            (bg, 2, vec![(1, json!(1))], ok()),
            (bw, 26, vec![(5, put_x(json!({"S": null})))], quoted()),
            (bw, 26, vec![(5, put_x(json!({"X": "a"})))], quoted()),
            (bw, 26, vec![(5, put_x(json!({"BOOL": "true"})))], quoted()),
            (bg, 101, vec![(5, read("true"))], one(count(100))),
            (bg, 101, vec![(5, read("TRUE"))], one(count(100))),
            (bg, 101, vec![(5, read("1"))], one(count(100))),
            (bg, 101, vec![(5, read("false"))], one(count(100))),
            (bg, 101, vec![(5, read("x"))], ser()),
            (
                bg,
                101,
                vec![(5, json!({"Keys": 1, "ConsistentRead": "true"}))],
                ser(),
            ),
            (bg, 101, vec![(0, read("true")), (5, num())], ser()),
            (bg, 101, vec![(0, num()), (5, read("true"))], ser()),
            (bg, 101, vec![(0, null_keys()), (5, num())], ser()),
            (bg, 101, vec![(0, num()), (5, null_keys())], ser()),
            (bw, 26, vec![(0, null_s()), (5, num())], ser()),
            (bw, 26, vec![(0, num()), (5, null_s())], ser()),
            (bw, 26, vec![(0, bool_text()), (5, num())], ser()),
            (bw, 26, vec![(0, num()), (5, bool_text())], ser()),
            (bw, 26, vec![(0, empty_value()), (5, num())], ser()),
            (bw, 26, vec![(0, num()), (5, empty_value())], ser()),
            (
                bw,
                26,
                vec![(0, json!([{"PutRequest": {}}])), (5, num())],
                ser(),
            ),
            (bg, 101, vec![(5, json!([]))], ser()),
            (bw, 26, vec![(5, json!([[]]))], ser()),
            (bw, 26, vec![(5, json!([{"PutRequest": []}]))], ser()),
            (bw, 26, vec![(5, put_x(json!({"S": 1})))], ser()),
            (bw, 26, vec![(5, empty_value())], quoted()),
        ];
        let failed: Vec<String> = cases
            .into_iter()
            .enumerate()
            .filter_map(|(row, (op, n, odd, expected))| {
                let got = match check_request_item_counts(op, &body(op, n, &odd)) {
                    Ok(()) => ok(),
                    Err(DynamoDbError::SerializationException(_)) => ser(),
                    Err(DynamoDbError::ValidationException(m)) => m,
                    Err(other) => format!("{other:?}"),
                };
                (got != expected).then(|| format!("row {row}: {got}"))
            })
            .collect();
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        assert!(check_request_item_counts("TransactWriteItems", &json!({})).is_ok());
        assert!(check_request_item_counts("Query", &transact("TransactGetItems", 101)).is_ok());
    }

    #[test]
    fn batch_get_tables_without_keys() {
        // The service's clauses, measured 2026-11-20 for rows 0 to 2,
        // 2026-11-21 for rows 3 to 8, 2026-11-25 for rows 4 and 6, and
        // 2026-11-25 and 2026-12-02 for rows 5 and 9 to 11. Rows 3 to 5 and 9
        // list the tables in name order, which is this server's order. The
        // service lists the same clauses in an order of its own, and in row 9
        // any 10 of the 11. Rows 6 and 7 compare the type only. Rows 10 and 11
        // pin this server's answer beside a count fault, which has the
        // service's type only: the service adds the null clause to the count
        // clause in row 10 and answers it alone in row 11.
        let null = |t: &str| {
            format!(
                "Value null at 'requestItems.{t}.member.keys' failed to satisfy constraint: Member must not be null"
            )
        };
        let one = |c: String| format!("1 validation error detected: {c}");
        let two =
            |a: &str, b: &str| format!("2 validation errors detected: {}; {}", null(a), null(b));
        let get = |items: Value| json!({ "RequestItems": items });
        let keys = || json!({"Keys": [{"pk": {"S": "a"}}]});
        let n_keys = |n: usize| json!({"Keys": vec![json!({"pk": {"S": "a"}}); n]});
        let ser = || "SerializationException".to_owned();
        let eleven: serde_json::Map<String, Value> =
            names(11).into_iter().map(|t| (t, json!({}))).collect();
        let ten: Vec<String> = names(10).iter().map(|t| null(t)).collect();
        let cases = [
            (get(json!({"t000": keys(), "t001": {}})), one(null("t001"))),
            (
                get(json!({"t000": keys(), "t001": {"Keys": null}})),
                one(null("t001")),
            ),
            (get(json!({"t000": {}})), one(null("t000"))),
            (get(json!({"t000": {}, "t001": {}})), two("t000", "t001")),
            (
                get(json!({"t000": {}, "t001": keys(), "t002": {"Keys": null}})),
                two("t000", "t002"),
            ),
            (
                get(json!({"zz": {}, "a": {}, "mmm": {}})),
                format!(
                    "3 validation errors detected: {}; {}; {}",
                    null("a"),
                    null("mmm"),
                    null("zz")
                ),
            ),
            (
                get(json!({"t000": {"Keys": null, "ConsistentRead": "x"}})),
                ser(),
            ),
            (
                get(json!({"t000": {"Keys": null, "ProjectionExpression": 5}})),
                ser(),
            ),
            (
                get(json!({"t000": {"Keys": []}})),
                one(
                    "Value at 'RequestItems.t000.member.Keys' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned(),
                ),
            ),
            (
                get(Value::Object(eleven)),
                format!("10 validation errors detected: {}", ten.join("; ")),
            ),
            (
                get(json!({"t000": {}, "t001": {"Keys": []}})),
                one(
                    "Value at 'RequestItems.t001.member.Keys' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned(),
                ),
            ),
            (
                get(json!({"t000": n_keys(60), "t001": n_keys(41), "t002": {}})),
                "Too many items requested for the BatchGetItem call".to_owned(),
            ),
        ];
        let failed: Vec<String> = cases
            .into_iter()
            .enumerate()
            .filter_map(|(row, (body, expected))| {
                let checked = serde_json::from_value::<BatchGetItemInput>(body)
                    .map_err(crate::deserialize_error)
                    .and_then(|input| check_batch_get(&input));
                let got = match checked {
                    Ok(()) => "Ok".to_owned(),
                    Err(DynamoDbError::SerializationException(_)) => ser(),
                    Err(DynamoDbError::ValidationException(m)) => m,
                    Err(other) => format!("{other:?}"),
                };
                (got != expected).then(|| format!("row {row}: {got}"))
            })
            .collect();
        assert!(failed.is_empty(), "{}", failed.join("\n"));
    }
}
