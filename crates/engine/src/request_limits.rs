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
//! [`check_batch_counts`] on the raw body ([`raw_checks`]) and
//! [`check_transact_count`], so they apply the checks in one order and return
//! the same text.
//!
//! The total count of a batch comes after every check of the body and ahead
//! of every check that reads a table: the service answers a type or enum
//! fault, a projection or name fault, the expression mix, a key listed twice
//! in a `BatchGetItem` table, a number it cannot read and an empty set ahead
//! of it, and the count ahead of a missing table and a key that does not
//! match the schema (measured 2026-12-09 and 2026-12-17). So
//! [`check_batch_total`] is the last of the handler's request checks
//! (`check_request` of each batch handler), and for a body over the total
//! the server runs those checks before authorization. The service reads a
//! number, an empty set and two type descriptors in a `BatchWriteItem` value
//! while it counts, in a table order of its own, and answers the count for
//! such a fault past the limit in that order (#2406). Here a number and an
//! empty set get their own text wherever they sit in that order. Two type
//! descriptors in a `BatchWriteItem` get the count, as before this check
//! moved. The deserializer reads a `B` text that the service reads and the
//! standard decoder refuses, such as `Y,Q=` (#1307), and goes on to the
//! values after it.

use std::borrow::Cow;

use std::collections::HashMap;
use std::fmt::Display;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::serde_helpers::check_types;
use extenddb_core::types::{
    BatchGetItemInput, EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE, NULL_SET_MEMBER,
    decode_member, decode_padded_base64, is_base64_refusal, read_request,
};
use extenddb_core::validation::table_name_length::{
    MAP_KEYS_MEMBER, member_clause, quoted_name_clauses,
};
use serde::Deserialize;
use serde::de::DeserializeOwned;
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

/// A table of a `BatchGetItem` whose name or `AttributesToGet` the service
/// refuses with the member's bounds, with the clause its name fails.
pub(crate) struct BoundedTable<'a> {
    table: &'a str,
    name_bound: Option<&'static str>,
    empty_attributes_to_get: bool,
}

/// The tables of a raw `BatchGetItem` body that fail a bound of the `TableName`
/// member or hold an empty `AttributesToGet`, in name order (the service lists
/// the tables of a body in an order of its own).
pub(crate) fn batch_get_members<'a>(
    body: &'a Value,
    limits: &LimitsConfig,
) -> Vec<BoundedTable<'a>> {
    let mut members: Vec<BoundedTable<'a>> = body
        .get("RequestItems")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter_map(|(table, entry)| {
            let member = BoundedTable {
                table,
                name_bound: member_clause(table, limits.max_table_name_length),
                empty_attributes_to_get: entry
                    .get("AttributesToGet")
                    .and_then(Value::as_array)
                    .is_some_and(Vec::is_empty),
            };
            (member.name_bound.is_some() || member.empty_attributes_to_get).then_some(member)
        })
        .collect();
    members.sort_unstable_by_key(|m| m.table);
    members
}

/// Whether `fault`, a refusal of a read, is for a value with no type or with
/// two types, which the service lists in the quoted form of its constraint
/// messages (see [`quoted_member_fault`]).
pub(crate) fn is_type_descriptor_fault(fault: &DynamoDbError) -> bool {
    matches!(fault, DynamoDbError::ValidationException(text)
        if [EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE].iter().any(|known| text.contains(known)))
}

/// The refusal of a `BatchGetItem` `body` that holds a value with no type or
/// two types beside a table name outside the `TableName` member's bounds or an
/// empty `AttributesToGet`. The service then lists those faults in the quoted
/// form: the map-key constraint list of the member's bounds for the name, and
/// `Value '[]' at 'requestItems.<table>.member.attributesToGet'`. A name of
/// 1 to 2 or 256 to 1024 characters gets neither, so the `AttributesToGet`
/// clause stands alone (measured 2026-12-30).
pub(crate) fn quoted_member_fault(body: &Value, limits: &LimitsConfig) -> Option<DynamoDbError> {
    let members = batch_get_members(body, limits);
    if members.is_empty() {
        return None;
    }
    let fault = read::<BatchGetItemInput>(Cow::Borrowed(body)).err()?;
    if !is_type_descriptor_fault(&fault) {
        return None;
    }
    let clauses = members.iter().flat_map(|m| {
        let name = m.name_bound.map(|_| {
            format!(
                "Value '{}' at 'requestItems' failed to satisfy constraint: {MAP_KEYS_MEMBER}",
                m.table
            )
        });
        let projection = m.empty_attributes_to_get.then(|| {
            format!(
                "Value '[]' at 'requestItems.{}.member.attributesToGet' failed to satisfy \
                 constraint: {AT_LEAST_ONE}",
                m.table
            )
        });
        [name, projection].into_iter().flatten()
    });
    Some(validation_refusal(clauses.collect()))
}

/// The clauses of a `GetItem` body that fails a bound of the `TableName`
/// member or holds an empty `AttributesToGet`, or none. The service lists
/// the `AttributesToGet` clause first, in the form of the member's bounds. With
/// a value with no type or two types in the body (`quoted`) it lists the name
/// clauses of [`quoted_name_clauses`] first and the `AttributesToGet` clause
/// as `Value '[]' at 'attributesToGet'` (measured 2026-12-30).
pub(crate) fn get_item_member_clauses(
    name: Option<&str>,
    empty_attributes_to_get: bool,
    quoted: bool,
    limits: &LimitsConfig,
) -> Vec<String> {
    if quoted {
        let mut clauses = name.map_or_else(Vec::new, |n| quoted_name_clauses(n, limits));
        if empty_attributes_to_get {
            clauses.push(format!(
                "Value '[]' at 'attributesToGet' failed to satisfy constraint: {AT_LEAST_ONE}"
            ));
        }
        return clauses;
    }
    let projection = empty_attributes_to_get.then(|| {
        format!("Value at 'AttributesToGet' failed to satisfy constraint: {AT_LEAST_ONE}")
    });
    let name = name
        .and_then(|n| member_clause(n, limits.max_table_name_length))
        .map(|bound| format!("Value at 'TableName' failed to satisfy constraint: {bound}"));
    [projection, name].into_iter().flatten().collect()
}

/// The constraint a member the request does not carry fails.
const NOT_NULL: &str = "Member must not be null";

/// The values of `ReturnValuesOnConditionCheckFailure`, as the service lists
/// them.
const ON_FAILURE_VALUES: &[&str] = &["ALL_OLD", "NONE"];

/// The values of `ReturnConsumedCapacity`, as the service lists them.
const CONSUMED_CAPACITY_VALUES: &[&str] = &["INDEXES", "TOTAL", "NONE"];

/// The failed constraints of one request, each worded as the service words
/// it, in the order the service reports them. The request checks of
/// `crate::partiql` and of `crate::older_form` build it.
#[derive(Default)]
pub(crate) struct Found(Vec<String>);

impl Found {
    /// A value that fails `constraint`, echoed as it was sent. A refusal
    /// lists the first [`MAX_PARTS`] faults, so a later fault is not kept.
    pub(crate) fn add(&mut self, value: &str, path: &str, constraint: &str) {
        if self.0.len() < MAX_PARTS {
            self.0.push(format!(
                "Value '{value}' at '{path}' failed to satisfy constraint: {constraint}"
            ));
        }
    }

    /// A member the request does not carry, kept as [`Found::add`] keeps a
    /// fault.
    pub(crate) fn null(&mut self, path: &str) {
        if self.0.len() < MAX_PARTS {
            self.0.push(format!(
                "Value null at '{path}' failed to satisfy constraint: {NOT_NULL}"
            ));
        }
    }

    /// An enum member's value, which must be one of `values`. The path and
    /// the value set are written only for a fault that is kept.
    pub(crate) fn one_of(&mut self, value: Option<&Value>, path: impl Display, values: &[&str]) {
        if let Some(Value::String(value)) = value
            && !values.contains(&value.as_str())
            && self.0.len() < MAX_PARTS
        {
            self.add(value, &path.to_string(), &crate::enum_constraint(values));
        }
    }

    /// A request object's `ReturnValuesOnConditionCheckFailure`.
    pub(crate) fn on_failure(&mut self, request: &Value, path: &str) {
        self.one_of(
            request.get("ReturnValuesOnConditionCheckFailure"),
            path,
            ON_FAILURE_VALUES,
        );
    }

    /// The request's `ReturnConsumedCapacity`.
    pub(crate) fn consumed_capacity(&mut self, body: &Value) {
        self.one_of(
            body.get("ReturnConsumedCapacity"),
            "returnConsumedCapacity",
            CONSUMED_CAPACITY_VALUES,
        );
    }

    /// The [`validation_refusal`] of the failed constraints, if any.
    pub(crate) fn into_result(self) -> Result<(), DynamoDbError> {
        if self.0.is_empty() {
            return Ok(());
        }
        Err(validation_refusal(self.0))
    }
}

/// The longest `ClientRequestToken`, in code points.
pub(crate) const MAX_CLIENT_REQUEST_TOKEN: usize = 36;

/// The constraint an empty string or list fails.
pub(crate) const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";

/// The constraint a value of 1 to `max` code points fails, if any. The
/// `TransactWriteItems` token check, the PartiQL request checks and the
/// `KMSMasterKeyId` check of `CreateTable` share it.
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
/// tables with too many items or none, in one refusal. The total is checked
/// later, by [`check_batch_total`].
///
/// # Errors
///
/// `ValidationException` for the first check that fails.
pub(crate) fn check_batch_counts(
    operation: &str,
    tables: &[(&str, Option<usize>)],
    members: &[BoundedTable<'_>],
) -> Result<(), DynamoDbError> {
    let get = operation == "BatchGetItem";
    let limit = batch_limit(operation);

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
        //
        // A table name outside the `TableName` member's bounds and an empty
        // `AttributesToGet` fail here too, each before the key count of the
        // same table (measured 2026-12-30).
        let failed: Vec<String> = over
            .then(|| format!("Value at 'RequestItems' failed to satisfy constraint: {too_many}"))
            .into_iter()
            .chain(tables.iter().flat_map(|&(t, count)| {
                let member = members.iter().find(|m| m.table == t);
                let name = member.and_then(|m| m.name_bound).map(|bound| {
                    format!("Value at 'RequestItems.{t}' failed to satisfy constraint: {bound}")
                });
                let projection = member.filter(|m| m.empty_attributes_to_get).map(|_| {
                    format!(
                        "Value at 'RequestItems.{t}.member.AttributesToGet' failed to satisfy \
                         constraint: {AT_LEAST_ONE}"
                    )
                });
                let keys = outside(count).map(|n| {
                    let bound = if n == 0 { AT_LEAST_ONE } else { &too_many };
                    format!(
                        "Value at 'RequestItems.{t}.member.Keys' failed to satisfy constraint: {bound}"
                    )
                });
                [name, projection, keys].into_iter().flatten()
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
            // With the table count clause the refusal quotes every entry.
            // Without it, it quotes the lists only. The handler refuses an
            // entry that is not a list when it reads the request.
            let quoted: Vec<_> = tables
                .iter()
                .copied()
                .filter(|&(_, n)| over || n.is_some())
                .collect();
            return Err(quoted_refusal(&quoted, &failed));
        }
    }
    Ok(())
}

/// The most keys (`BatchGetItem`) or write requests (`BatchWriteItem`) one
/// batch holds in all its tables, which is also its most tables.
fn batch_limit(operation: &str) -> usize {
    if operation == "BatchGetItem" {
        MAX_BATCH_GET_KEYS
    } else {
        MAX_BATCH_WRITE_ITEMS
    }
}

/// Check the total of the key or write-request `counts` of a `BatchGetItem`
/// or `BatchWriteItem`, after every other check of the body (see the module
/// docs).
///
/// # Errors
///
/// `ValidationException` when the total is over the operation's limit.
pub(crate) fn check_batch_total(
    operation: &str,
    counts: impl IntoIterator<Item = usize>,
) -> Result<(), DynamoDbError> {
    if counts.into_iter().sum::<usize>() > batch_limit(operation) {
        return Err(DynamoDbError::ValidationException(format!(
            "Too many items requested for the {operation} call"
        )));
    }
    Ok(())
}

/// Refuse a batch or transaction request whose counts fall outside the
/// operation's limits, reading the counts from the raw request body.
///
/// Runs [`check_batch_counts`] or [`check_transact_count`], the checks the
/// handlers run on the parsed request. A batch outside the counts of
/// [`check_batch_counts`] that holds a value of another JSON type or a `B`
/// text the service does not decode gets a `SerializationException` instead,
/// as `type_fault` says. A batch within
/// those counts and over its total gets the handler's request checks, which
/// end with [`check_batch_total`], so it is refused with the first fault the
/// handler finds in the body. A body whose top-level container is missing or
/// not the expected type is left to the handler, which rejects it when it
/// parses the request. Any other operation passes.
///
/// # Errors
///
/// Returns the error the operation's handler returns for the same request,
/// or the `SerializationException` of `type_fault`.
pub fn check_request_item_counts(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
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
            if operation == "BatchGetItem"
                && let Some(fault) = quoted_member_fault(body, limits)
            {
                return Err(fault);
            }
            let (bounds, total) = raw_checks(operation, body, limits);
            bounds.map_err(|count| type_fault(operation, body).unwrap_or(count))?;
            if let Err(count) = total {
                // The body is read in place, so no second copy of it is made
                // before authorization.
                let checked = if operation == "BatchGetItem" {
                    crate::batch_get_item::check_request(Cow::Borrowed(body), limits).map(drop)
                } else {
                    crate::batch_write_item::check_request(Cow::Borrowed(body), limits).map(drop)
                };
                return Err(checked.err().unwrap_or(count));
            }
        }
        _ => {}
    }
    Ok(())
}

/// [`check_batch_counts`] and [`check_batch_total`] of a raw batch `body`,
/// each on its own: the count of an entry of `RequestItems` is the length of
/// its `Keys` (`BatchGetItem`) or of its list (`BatchWriteItem`), or `None`
/// when that is not an array. Both pass when `RequestItems` is not an object.
pub(crate) fn raw_checks(
    operation: &str,
    body: &Value,
    limits: &LimitsConfig,
) -> (Result<(), DynamoDbError>, Result<(), DynamoDbError>) {
    let Some(map) = body.get("RequestItems").and_then(Value::as_object) else {
        return (Ok(()), Ok(()));
    };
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
    let total = check_batch_total(operation, tables.iter().filter_map(|t| t.1));
    // The service lists the tables in an order of its own, so they are listed
    // sorted for a stable message.
    let mut tables = tables;
    tables.sort_unstable_by_key(|t| t.0);
    let members = if operation == "BatchGetItem" {
        batch_get_members(body, limits)
    } else {
        Vec::new()
    };
    (check_batch_counts(operation, &tables, &members), total)
}

/// `body` read as `T` in one [`read_request`], as `crate::read_body` reads
/// the body of an item operation: an owned body is moved into it, and a
/// borrowed one is read in place.
pub(crate) fn read<T: DeserializeOwned>(body: Cow<'_, Value>) -> Result<T, DynamoDbError> {
    read_request(|| match body {
        Cow::Owned(body) => serde_json::from_value(body),
        Cow::Borrowed(body) => T::deserialize(body),
    })
    .map_err(crate::deserialize_error)
}

/// The answer to `fault`, the deserializer's refusal of an `operation` body
/// over its total count `count`, which a refusal of the `bounds` comes ahead
/// of. On a fault it finds while it reads the body ([`read_fault`]), the
/// service reads the values again in request order, and `reread` is the
/// first fault of that read ([`reread_fault`]). That fault answers when it is
/// a `B` text the service does not read, or when the deserializer refused a
/// `B` text with no message. A table name of a bad length answers ahead of
/// any other fault of the read, as `name_ahead_of_read_fault` says. With no such fault, the bounds or the count
/// answer a `B` text refused with no message, and two type descriptors in a
/// `BatchWriteItem` (#2406). Any other fault keeps its text.
pub(crate) fn over_total(
    operation: &str,
    fault: DynamoDbError,
    bounds: &Result<(), DynamoDbError>,
    count: &DynamoDbError,
    reread: Option<String>,
    name_check: impl FnOnce() -> Result<(), DynamoDbError>,
) -> DynamoDbError {
    let no_message =
        matches!(&fault, DynamoDbError::SerializationException(text) if text.is_empty());
    let two_types = operation == "BatchWriteItem"
        && matches!(&fault, DynamoDbError::ValidationException(text) if text.contains(MULTI_ATTRIBUTE_VALUE));
    match reread {
        Some(text) if no_message || (read_fault(&fault) && is_base64_refusal(&text)) => {
            crate::serialization_exception(text)
        }
        _ if no_message || two_types => bounds.clone().err().unwrap_or_else(|| count.clone()),
        _ => crate::name_ahead_of_read_fault(fault, name_check),
    }
}

/// Whether the service finds `fault`, a refusal of the deserializer, while it
/// reads the request: a payload of another JSON type, an unknown or second
/// type descriptor, no type descriptor or an `SS` member that is not a string.
/// An unknown enum value, an empty set, a `NULL` of false and a set member
/// listed twice keep their own text after a `B` text without its padding
/// (measured 2026-12-17, each body twice).
fn read_fault(fault: &DynamoDbError) -> bool {
    match fault {
        DynamoDbError::SerializationException(_) => true,
        DynamoDbError::ValidationException(text) => [
            EMPTY_ATTRIBUTE_VALUE,
            MULTI_ATTRIBUTE_VALUE,
            NULL_SET_MEMBER,
        ]
        .iter()
        .any(|known| text.contains(known)),
        _ => false,
    }
}

/// The first fault of the service's second read of `values`, the values of a
/// batch body over its total count, in request order, or `None`. A `B` text
/// or `BS` member that [`decode_padded_base64`] reads passes, the texts that
/// only its second reading reads among them (#1307), and any other gets its
/// refusal, such as the length text for `YQ`, `Buffer is too short for
/// base64 encoding` for one byte and no message for `==`. A payload of the
/// wrong JSON type gets its text, as [`check_types`] words it. Measured
/// 2026-12-17, each body twice (the rows of `TestBatchTotalCountOrder`).
pub(crate) fn reread_fault<'a>(values: impl IntoIterator<Item = &'a Value>) -> Option<String> {
    values
        .into_iter()
        .find_map(|value| check_types(value, decode_padded_base64).err())
}

/// The refusal of the first `B` value or `BS` member of `values` that does
/// not decode with its padding, unless a fault of the wrong JSON type comes
/// first, which the deserializer reports. The service reads the items and
/// keys in request order, inside a value too, as it reads `PartiQL` parameters
/// in its first pass, so [`check_types`] reads them. Measured
/// 2026-12-02 and 2026-12-03, each body twice, on a table that does not
/// exist: `{"S": 1}` ahead of `{"B": "YQ"}` answers `NUMBER_VALUE cannot be
/// converted to String`, in an item, an `M` and an `L`, and so does
/// `{"SS": [1]}`. A `BS` member that is an object or a number is a fault at
/// its place. An unknown type descriptor, a second type descriptor, a null
/// payload and a null member of a `BS` or an `L` are not: the length text of
/// `YQ` comes first.
pub(crate) fn padding_refusal<'a>(values: impl IntoIterator<Item = &'a Value>) -> Option<String> {
    reread_fault(values).filter(|text| is_base64_refusal(text))
}

/// The JSON a member of a batch request takes, for [`other_type`].
enum Member {
    /// A string.
    Text,
    /// A `B` text or a `BS` member: a string that [`decode_member`] reads.
    Binary,
    /// A boolean.
    Flag,
    /// An array of the inner member.
    List(&'static Member),
    /// An object whose every value is the inner member.
    Map(&'static Member),
    /// An object with these members. Any other member is not read.
    Struct(&'static [(&'static str, Member)]),
    /// An attribute value: a `Struct` that holds one of these members.
    Union(&'static [(&'static str, Member)]),
    /// A write request: a `Struct`, or an empty array or an array of one or two
    /// nulls, which the service reads as a request with no members. An array of
    /// three nulls or more is a fault here, and `[]` or `[null]` is a fault at
    /// each other place where an object goes (measured 2026-12-19).
    Request(&'static [(&'static str, Member)]),
    /// A member that its `Struct` holds: the `Item` of a `PutRequest` and the
    /// `Key` of a `DeleteRequest`.
    Required(&'static Member),
}

/// What [`other_type`] finds in a body besides a value of another JSON type.
/// The service refuses a body that holds both (measured 2026-12-19 and
/// 2026-12-20).
#[derive(Default)]
struct Seen {
    /// A write request that the service reads as one with no members.
    empty_request: bool,
    /// A null element of a list or value of a map, a `Required` member that
    /// is absent or null, a `Union` that does not hold exactly one of its
    /// members with a value other than null, or a string where a boolean
    /// goes.
    refused: bool,
    /// A `Binary` text ahead of the first `empty_request` that is read
    /// without its padding and refused with it, whose refusal
    /// [`decode_member`] keeps for a later refused text.
    noted: bool,
}

static ATTRIBUTE_VALUE: Member = Member::Union(&[
    ("S", Member::Text),
    ("N", Member::Text),
    ("B", Member::Binary),
    ("SS", Member::List(&Member::Text)),
    ("NS", Member::List(&Member::Text)),
    ("BS", Member::List(&Member::Binary)),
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
        Member::Map(&Member::List(&Member::Request(&[
            (
                "PutRequest",
                Member::Struct(&[("Item", Member::Required(&Member::Map(&ATTRIBUTE_VALUE)))]),
            ),
            (
                "DeleteRequest",
                Member::Struct(&[("Key", Member::Required(&Member::Map(&ATTRIBUTE_VALUE)))]),
            ),
        ]))),
    ),
    ("ReturnConsumedCapacity", Member::Text),
    ("ReturnItemCollectionMetrics", Member::Text),
]);

/// serde's error for the first value in `value` of another JSON type than
/// `member`, or the refusal of [`decode_member`] for a `Binary` text, in the
/// order the body holds its members. A null is an absent member, and a string
/// that [`reads_as_boolean`] is a boolean. With no such error, `seen` holds
/// what the body holds of [`Seen`]. A refused text after a write request
/// written as `[]` or as one or two nulls has no message, unless a text
/// ahead of that request was noted (measured 2026-12-25, each body twice).
/// A write request written as `{}` or `{"PutRequest": null}` keeps the text.
fn other_type(value: &Value, member: &Member, seen: &mut Seen) -> Option<String> {
    match (member, value) {
        (_, Value::Null) | (Member::Text, Value::String(_)) | (Member::Flag, Value::Bool(_)) => {
            None
        }
        (Member::Binary, Value::String(text)) => match decode_member(text) {
            Ok(_) => {
                // A text the unpadded decoder reads is refused padded only when its
                // length is not a multiple of 4.
                seen.noted |= !seen.empty_request && text.len() % 4 != 0;
                None
            }
            Err(_) if seen.empty_request && !seen.noted => Some(String::new()),
            Err(refusal) => Some(refusal),
        },
        (Member::Flag, Value::String(text)) if reads_as_boolean(text) => {
            seen.refused = true;
            None
        }
        (Member::Request(_), Value::Array(values))
            if values.len() <= 2 && values.iter().all(Value::is_null) =>
        {
            seen.empty_request = true;
            None
        }
        (Member::Required(inner), _) => other_type(value, inner, seen),
        (Member::List(inner), Value::Array(values)) => {
            seen.refused |= values.iter().any(Value::is_null);
            values.iter().find_map(|v| other_type(v, inner, seen))
        }
        (Member::Map(inner), Value::Object(entries)) => {
            seen.refused |= entries.values().any(Value::is_null);
            entries.values().find_map(|v| other_type(v, inner, seen))
        }
        (
            Member::Struct(members) | Member::Union(members) | Member::Request(members),
            Value::Object(entries),
        ) => {
            let named = |name: &str| members.iter().find(|(m, _)| *m == name).map(|(_, m)| m);
            seen.refused |= if let Member::Union(_) = member {
                entries.len() != 1
                    || entries
                        .iter()
                        .any(|(name, v)| v.is_null() || named(name).is_none())
            } else {
                members.iter().any(|(name, m)| {
                    matches!(m, Member::Required(_))
                        && entries.get(*name).is_none_or(Value::is_null)
                })
            };
            entries
                .iter()
                .find_map(|(name, v)| other_type(v, named(name)?, seen))
        }
        (Member::Text | Member::Binary, _) => {
            String::deserialize(value).err().map(|e| e.to_string())
        }
        (Member::Flag, _) => bool::deserialize(value).err().map(|e| e.to_string()),
        (Member::List(_), _) => Vec::<IgnoredAny>::deserialize(value)
            .err()
            .map(|e| e.to_string()),
        (Member::Map(_) | Member::Struct(_) | Member::Union(_) | Member::Request(_), _) => {
            HashMap::<String, IgnoredAny>::deserialize(value)
                .err()
                .map(|e| e.to_string())
        }
    }
}

/// The `SerializationException` for a batch body that holds a value of
/// another JSON type than its member's, in any table. The service answers
/// that ahead of the counts, whatever faults the other tables hold (measured
/// 2026-11-20, 2026-11-21 and 2026-12-02). It reads a null as an absent
/// member, a string where a boolean goes as a boolean when
/// [`reads_as_boolean`] says so, an empty array or an array of one or two
/// nulls in place of a write request as a request with no members, and no
/// member that the request does not name. Each of these keeps the count
/// clause: measured 2026-11-20, 2026-11-21 and 2026-12-02, 2026-11-25 for
/// `"TRUE"`, `"True"`, `"1"`, `"yes"`, `"FALSE"` and `"0"`, and 2026-12-19
/// for the arrays. A body that holds such an array and a value of
/// [`Seen::refused`] gets a `SerializationException` with no message, as on
/// the service (measured 2026-12-19 and 2026-12-20). A null member of a
/// `Struct` or a `Request` that is not `Required`, such as a null
/// `PutRequest` or `ReturnConsumedCapacity`, is not such a value, and
/// neither is a member that it does not name.
///
/// The text is serde's type error for the value of another type that the
/// body holds first: the server parses a body with its members in the order
/// the client wrote them. Of two such values, the service names the first
/// too, such as a `ReturnConsumedCapacity` of `1` ahead of `RequestItems`
/// (measured 2026-12-19). serde's text starts with `invalid type` and quotes
/// a string value, after the prefix of [`crate::serialization_exception`].
/// It is not read for the phrases of [`crate::deserialize_error`]: the
/// service answers a `SerializationException` to a string such as
/// `"may not be empty"` where a boolean goes (measured 2026-12-19).
///
/// The service decodes each `B` text and `BS` member while it reads the
/// body, so a text it refuses is answered ahead of the counts too, in the
/// body's order with the values of another type, as [`read_request`] reads
/// them: `!` gets `Buffer is too short for base64 encoding`, and `YQ` is read,
/// unless a later text is refused, which then gets the length text of `YQ`
/// (measured 2026-12-25, each body twice).
fn type_fault(operation: &str, body: &Value) -> Option<DynamoDbError> {
    let request = if operation == "BatchGetItem" {
        &BATCH_GET
    } else {
        &BATCH_WRITE
    };
    let mut seen = Seen::default();
    if let Some(fault) = read_request(|| other_type(body, request, &mut seen)) {
        return Some(crate::serialization_exception(fault));
    }
    (seen.empty_request && seen.refused)
        .then_some(DynamoDbError::SerializationException(String::new()))
}

#[cfg(test)]
#[path = "request_limits_binary_tests.rs"]
mod binary_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn check(operation: &str, body: &Value) -> Result<(), DynamoDbError> {
        check_request_item_counts(operation, body, &LimitsConfig::default())
    }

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
        let keys = |n: usize| -> Vec<Value> {
            (0..n)
                .map(|i| json!({"pk": {"S": format!("k{i}")}}))
                .collect()
        };
        let map: serde_json::Map<String, Value> = tables
            .iter()
            .map(|(t, n)| ((*t).to_owned(), json!({"Keys": keys(*n)})))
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
    fn found_keeps_the_faults_that_a_refusal_lists() {
        // Of 13 faults the refusal lists and counts the first 10, as the
        // service does for 12 `Expected` entries with a bad operator
        // (measured 2026-12-17). The list keeps no more than those.
        let mut found = Found::default();
        for n in 0..11 {
            found.add("BOGUS", &format!("e{n}"), "c");
        }
        found.null("item");
        found.one_of(Some(&json!("BOGUS")), "returnValues", &["NONE"]);
        assert_eq!(found.0.len(), MAX_PARTS);
        let m = message(found.into_result());
        assert!(
            m.starts_with("10 validation errors detected: Value 'BOGUS' at 'e0' "),
            "{m}"
        );
        assert!(
            m.ends_with("Value 'BOGUS' at 'e9' failed to satisfy constraint: c"),
            "{m}"
        );
    }

    #[test]
    fn transactions_outside_the_limits_fail() {
        for (op, member) in [
            ("TransactGetItems", "TransactGetItem"),
            ("TransactWriteItems", "TransactWriteItem"),
        ] {
            assert!(check(op, &transact(op, 1)).is_ok());
            assert!(check(op, &transact(op, 100)).is_ok());
            let m = message(check(op, &transact(op, 101)));
            assert!(m.starts_with(&format!("1 validation error detected: Value '[{member}, ")));
            assert!(m.ends_with("Member must have length less than or equal to 100"));
            assert_eq!(m.matches(member).count(), 101);
            assert_eq!(
                message(check(op, &transact(op, 0))),
                "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
            );
        }
    }

    #[test]
    fn batch_get_limits_in_order() {
        assert!(check("BatchGetItem", &bgi(&[("a", 100)])).is_ok());
        assert_eq!(
            message(check("BatchGetItem", &bgi(&[]))),
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
        );
        // 101 tables of one key each: the table count is reported, not the total.
        let many = names(101);
        let tables: Vec<(&str, usize)> = many.iter().map(|t| (t.as_str(), 1)).collect();
        assert_eq!(
            message(check("BatchGetItem", &bgi(&tables))),
            "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to 100"
        );
        assert_eq!(
            message(check("BatchGetItem", &bgi(&[("t-a", 60), ("t-b", 41)]))),
            "Too many items requested for the BatchGetItem call"
        );
        // A fault of the body comes ahead of the total (measured 2026-12-09).
        let mut body = bgi(&[("t-a", 60), ("t-b", 41)]);
        body["RequestItems"]["t-a"]["ProjectionExpression"] = json!("a,,b");
        assert_eq!(
            message(check("BatchGetItem", &body)),
            "Invalid ProjectionExpression: Syntax error; token: \",\", near: \",,b\""
        );
    }

    #[test]
    fn batch_write_limits_in_order() {
        assert!(check("BatchWriteItem", &bwi(&[("a", 25)])).is_ok());
        assert_eq!(
            message(check("BatchWriteItem", &bwi(&[]))),
            "The requestItems parameter is required for BatchWriteItem"
        );
        assert_eq!(
            message(check("BatchWriteItem", &bwi(&[("t-a", 13), ("t-b", 13)]))),
            "Too many items requested for the BatchWriteItem call"
        );
        let mut body = bwi(&[("t-a", 13), ("t-b", 13)]);
        body["ReturnConsumedCapacity"] = json!("BOGUS");
        assert!(
            message(check("BatchWriteItem", &body)).starts_with(
                "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity'"
            )
        );
        // Two type descriptors, in the first request of a table too, keep the
        // count (see the module docs).
        let mut body = bwi(&[("t-a", 13), ("t-b", 13)]);
        body["RequestItems"]["t-a"][0]["PutRequest"]["Item"]["v"] = json!({"S": "a", "N": "1"});
        assert_eq!(
            message(check("BatchWriteItem", &body)),
            "Too many items requested for the BatchWriteItem call"
        );
    }

    #[test]
    fn each_handler_checks_the_total() {
        // A dev-mode build and the WebAssembly build run no check before the
        // handler, so the handler's own total is the only one there.
        let limits = LimitsConfig::default();
        let body = bgi(&[("t-a", 60), ("t-b", 41)]);
        let get = crate::batch_get_item::check_request(Cow::Owned(body), &limits);
        assert_eq!(
            message(get.map(drop)),
            "Too many items requested for the BatchGetItem call"
        );
        let body = bwi(&[("t-a", 13), ("t-b", 13)]);
        let write = crate::batch_write_item::check_request(Cow::Owned(body), &limits);
        assert_eq!(
            message(write.map(drop)),
            "Too many items requested for the BatchWriteItem call"
        );
    }

    #[test]
    fn the_service_reads_these_refused_texts() {
        // Measured 2026-12-17 in a batch over the total, each body twice. The
        // standard decoder refuses each text, and the second reading of
        // `decode_padded_base64` reads the first ones (#1307).
        for text in [
            "_w==",
            "-w==",
            "Y=Q=",
            "=YQ=",
            "Y(Q=",
            "Y{Q=",
            "Y\u{7f}Q=",
            "YWJjY,Q=",
        ] {
            assert_eq!(reread_fault([&json!({ "B": text })]), None, "{text}");
        }
        for text in [
            "==", "-_-_", "YQ=A", "YQ==YQ==", "Y,QjYQ==", "!!!!", "Y Q=", "Y'Q=", "YQ\u{e9}",
            "w_==", "YQ,=", ",,==",
        ] {
            let fault = reread_fault([&json!({ "B": text })]);
            assert!(
                fault.is_some_and(|refusal| is_base64_refusal(&refusal)),
                "{text}"
            );
        }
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
                let got = message(check(op, &body));
                (got != expected).then(|| format!("row {row}: {got}"))
            })
            .collect();
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        // The quoted map lists the tables in name order, whatever order they
        // come in.
        let (_, _, expected) = bw(&[("a", 1), ("b", 26)], &[MAP_VALUE]);
        let got = check_batch_counts("BatchWriteItem", &[("b", Some(26)), ("a", Some(1))], &[]);
        assert_eq!(message(got), expected);
    }

    #[test]
    fn malformed_entries_in_order() {
        // Measured 2026-11-20 and 2026-11-21, 2026-11-25 for rows 17 and 18,
        // and 2026-12-02 for rows 4, 13, 15, 17 to 33 and 35 to 37. Rows 0 to 3,
        // 6, 7, 20, 21 to 33, 35 and 36 have the service's error type. Rows 13
        // to 15 and 37 have its text outside the quoted map. Rows 4 and 34 have
        // its error type and constraint: since 2026-12-18 it sends that clause
        // without the quoted map (#2535). Rows 8 to 10 and 16 to 19 pin this
        // server's answer, which has the service's type only. Rows 5, 11 and
        // 12 are within the counts, where the check passes. Rows 22 to 31 hold
        // a fault that a typed parse stops at in an earlier table and a value
        // of another type in a later one, then the two in the other order.
        // Row 38, a table with no requests beside a map where a list goes,
        // has the service's error type (measured 2026-12-18). So do rows 39
        // to 47 (measured 2026-12-19). Rows 39 and 40 hold
        // a string with a phrase of a `ValidationException` text where a
        // boolean goes, and rows 41 and 42 a number at the second element of a
        // list. The service reads an empty array in place of a write request as
        // a request with no members, so rows 34 and 43 get the count clause, as
        // row 4 does. It refuses an array that holds a value there (rows 44 and
        // 45), and an empty array in place of a key or an attribute value (rows
        // 46 and 47). Row 48 holds a `ReturnConsumedCapacity` of 1 ahead of
        // `RequestItems` and a number as a later write request. The service
        // names the member written first (measured 2026-12-19), so the row
        // checks the text, which names the type `ReturnConsumedCapacity` takes.
        // Rows 49 and 50 hold two values of another type in two tables and in
        // one list. The service names the one written first there too
        // (measured 2026-12-19).
        // Row 51 holds a phrase of a `ValidationException` text as a table
        // value. Rows 52 to 67 put a value of another type at
        // each member the walk reads that no earlier row reaches: the
        // `DeleteRequest` key, `N`, `B`, each set, `M`, `L`, `NULL`, the
        // `Return` members, a key of a `BatchGetItem`, `ProjectionExpression`,
        // `ExpressionAttributeNames` and `AttributesToGet`. Rows 49 to 67 have
        // the service's error type (measured 2026-12-19).
        // Rows 68 to 76 put an array with a null in it in place of a write
        // request or a key (measured 2026-12-19), and rows 77 to 84 hold more
        // forms of these. Rows 85 to 92 and 95 put `[null, null]` or `[null]`
        // in place of a write request beside another value, and rows 93 and 94
        // put `[null]` or `[]` there beside a null within the counts, where the
        // check passes. Rows 96 to 128 and 129 to 161 are the rows of `beside`
        // with `[]` and with `[null]` (measured 2026-12-19 and 2026-12-20).
        let many = names(101);
        const AHEAD: usize = usize::MAX;
        // `n` tables of one item each, with the value of `odd` at its indexes.
        // The members of a value at `AHEAD` go ahead of `RequestItems`.
        let body = |op: &str, n: usize, odd: &[(usize, Value)]| {
            let tables: Vec<(&str, usize)> = many[..n].iter().map(|t| (t.as_str(), 1)).collect();
            let mut body = if op == "BatchGetItem" {
                bgi(&tables)
            } else {
                bwi(&tables)
            };
            for (i, value) in odd {
                if *i == AHEAD {
                    let mut ahead = value.as_object().unwrap().clone();
                    ahead.extend(body.as_object().unwrap().clone());
                    body = Value::Object(ahead);
                } else {
                    body["RequestItems"][many[*i].as_str()] = value.clone();
                }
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
        // A write list of one put of the item `v`, and of one delete of the key `v`.
        let item = |v: Value| json!([{"PutRequest": {"Item": v}}]);
        let key = |v: Value| json!([{"DeleteRequest": {"Key": v}}]);
        // A get of one key with its member `m` set to `v`.
        let get = |m: &str, v: Value| {
            let mut entry = json!({"Keys": [{"pk": {"S": "a"}}]});
            entry[m] = v;
            entry
        };
        // A get of one key with the `ConsistentRead` string `v`.
        let read = |v: &str| get("ConsistentRead", json!(v));
        // Faults that a typed parse stops at, and a value of another type.
        let null_keys = || json!({"Keys": null});
        let null_s = || put_x(json!({"S": null}));
        let bool_text = || put_x(json!({"BOOL": "true"}));
        let empty_value = || put_x(json!({}));
        let num = || json!(1);
        let ser = || "SerializationException".to_owned();
        // A `SerializationException` with no message.
        let bare = String::new;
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
            (bw, 26, vec![(5, json!([[]]))], quoted()),
            (bw, 26, vec![(5, json!([{"PutRequest": []}]))], ser()),
            (bw, 26, vec![(5, put_x(json!({"S": 1})))], ser()),
            (bw, 26, vec![(5, empty_value())], quoted()),
            (bw, 2, vec![(0, json!([])), (1, json!({"x": 1}))], ser()),
            (bg, 101, vec![(5, read("may not be empty"))], ser()),
            (
                bw,
                26,
                vec![(5, put_x(json!({"BOOL": "parameter values were invalid"})))],
                ser(),
            ),
            (
                bg,
                101,
                vec![(5, json!({"Keys": [{"pk": {"S": "a"}}, 1]}))],
                ser(),
            ),
            (
                bw,
                26,
                vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, 1]))],
                ser(),
            ),
            (
                bw,
                26,
                vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, []]))],
                quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
            ),
            (bw, 26, vec![(5, json!([[1]]))], ser()),
            (bw, 26, vec![(5, json!([[{}]]))], ser()),
            (bg, 101, vec![(5, json!({"Keys": [[]]}))], ser()),
            (bw, 26, vec![(5, put_x(json!({"L": [[]]})))], ser()),
            (
                bw,
                26,
                vec![
                    (AHEAD, json!({"ReturnConsumedCapacity": 1})),
                    (5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, 1])),
                ],
                "Start of structure or map found where not expected: invalid type: integer `1`, expected a string".to_owned(),
            ),
            (
                bw,
                26,
                vec![(3, json!(1)), (9, put_x(json!({"S": 1})))],
                "Start of structure or map found where not expected: invalid type: integer `1`, expected a sequence".to_owned(),
            ),
            (
                bw,
                26,
                vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}, "x": {"S": 1}}}}, 1]))],
                "Start of structure or map found where not expected: invalid type: integer `1`, expected a string".to_owned(),
            ),
            (bw, 26, vec![(5, json!("may not be empty"))], ser()),
            (
                bw,
                26,
                vec![(5, json!([{"DeleteRequest": {"Key": {"pk": {"S": 1}}}}]))],
                ser(),
            ),
            (bw, 26, vec![(5, put_x(json!({"N": 1})))], ser()),
            (bw, 26, vec![(5, put_x(json!({"B": 1})))], ser()),
            (bw, 26, vec![(5, put_x(json!({"SS": ["a", 1]})))], ser()),
            (bw, 26, vec![(5, put_x(json!({"NS": ["1", 1]})))], ser()),
            (bw, 26, vec![(5, put_x(json!({"BS": ["YQ==", 1]})))], ser()),
            (bw, 26, vec![(5, put_x(json!({"M": {"a": {"S": 1}}})))], ser()),
            (
                bw,
                26,
                vec![(5, put_x(json!({"L": [{"S": "a"}, {"S": 1}]})))],
                ser(),
            ),
            (bw, 26, vec![(5, put_x(json!({"NULL": 1})))], ser()),
            (
                bw,
                26,
                vec![(AHEAD, json!({"ReturnConsumedCapacity": 1}))],
                ser(),
            ),
            (
                bw,
                26,
                vec![(AHEAD, json!({"ReturnItemCollectionMetrics": 1}))],
                ser(),
            ),
            (bg, 101, vec![(5, json!({"Keys": [{"pk": {"S": 1}}]}))], ser()),
            (bg, 101, vec![(5, get("ProjectionExpression", json!(1)))], ser()),
            (
                bg,
                101,
                vec![(5, get("ExpressionAttributeNames", json!({"#a": 1})))],
                ser(),
            ),
            (bg, 101, vec![(5, get("AttributesToGet", json!(["a", 1])))], ser()),
            (
                bg,
                101,
                vec![(AHEAD, json!({"ReturnConsumedCapacity": 1}))],
                ser(),
            ),
            (bw, 26, vec![(5, json!([[null]]))], quoted()),
            (bw, 26, vec![(5, json!([[null, null]]))], quoted()),
            (
                bw,
                26,
                vec![(5, json!([[null], {"PutRequest": {"Item": {"pk": {"S": "a"}}}}]))],
                quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
            ),
            (bw, 26, vec![(5, json!([[null, null, null]]))], ser()),
            (bw, 26, vec![(5, json!([[null, {}]]))], ser()),
            (bw, 26, vec![(5, json!([[{}, null]]))], ser()),
            (bw, 26, vec![(5, json!([[null, []]]))], ser()),
            (bw, 26, vec![(5, json!([[[null]]]))], ser()),
            (bg, 101, vec![(5, json!({"Keys": [[null]]}))], ser()),
            (
                bw,
                26,
                vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, [null]]))],
                quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
            ),
            (bw, 26, vec![(0, json!([[null]]))], quoted()),
            (bw, 26, vec![(13, json!([[null]]))], quoted()),
            (bw, 26, vec![(25, json!([[null]]))], quoted()),
            (bw, 26, vec![(5, json!([[null, null, null, null]]))], ser()),
            (bw, 26, vec![(5, json!([[null, 1]]))], ser()),
            (bw, 26, vec![(5, json!([[null, "a"]]))], ser()),
            (
                bw,
                26,
                vec![(5, json!([[null, {"PutRequest": {"Item": {"pk": {"S": "a"}}}}]]))],
                ser(),
            ),
            (bw, 26, vec![(5, json!([[null, null]])), (7, json!(null))], bare()),
            (bw, 26, vec![(5, json!([[null, null]])), (7, json!([{"PutRequest": null}]))], quoted()),
            (bw, 26, vec![(5, json!([[null, null]])), (7, json!([{"DeleteRequest": null}]))], quoted()),
            (
                bw,
                26,
                vec![(AHEAD, json!({"ReturnConsumedCapacity": null})), (5, json!([[null, null]]))],
                quoted(),
            ),
            (
                bw,
                26,
                vec![(AHEAD, json!({"ReturnItemCollectionMetrics": null})), (5, json!([[null, null]]))],
                quoted(),
            ),
            (bw, 26, vec![(5, json!([[null, null]])), (7, json!([{"PutRequest": {}}]))], bare()),
            (
                bw,
                26,
                vec![(5, json!([[null], [null]]))],
                quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
            ),
            (bw, 26, vec![(5, json!([[null]])), (7, json!([[null]]))], quoted()),
            (bw, 2, vec![(0, json!([[null]])), (1, json!(null))], ok()),
            (bw, 2, vec![(0, json!([[]])), (1, json!(null))], ok()),
            (
                bw,
                26,
                vec![(5, json!([[null]])), (7, put_x(json!({"M": {"a": {"S": "b", "X": null}}})))],
                bare(),
            ),
        ];
        // Each value beside the empty write request `e` at t005: the service
        // answers the first 25 with a `SerializationException` with no message
        // and the last 8 with the count clause (measured 2026-12-19 and
        // 2026-12-20, for `[]` and `[null]`).
        let beside = |e: Value| {
            [
                (vec![(5, json!([e, null]))], bare()),
                (vec![(5, json!([null, e]))], bare()),
                (vec![(5, json!([e, {"PutRequest": {"Item": {"pk": {"S": "a"}}}}, null]))], bare()),
                (vec![(5, json!([e, {"PutRequest": {"Item": {"pk": null}}}]))], bare()),
                (vec![(5, json!([e])), (7, json!(null))], bare()),
                (vec![(3, json!(null)), (5, json!([e]))], bare()),
                (vec![(5, json!([e])), (7, json!([null]))], bare()),
                (vec![(5, json!([e])), (7, item(json!(null)))], bare()),
                (vec![(5, json!([e])), (7, item(json!({"pk": null})))], bare()),
                (vec![(5, json!([e])), (7, item(json!({"pk": {"S": null}})))], bare()),
                (vec![(5, json!([e])), (7, item(json!({"pk": {"S": "a"}, "NULL": null})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"L": [null]})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"M": {"a": null}})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"SS": [null]})))], bare()),
                (vec![(5, json!([e])), (7, key(json!(null)))], bare()),
                (vec![(5, json!([e])), (7, key(json!({"pk": null})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"X": "a"})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"S": "a", "N": "1"})))], bare()),
                (vec![(5, json!([e])), (7, empty_value())], bare()),
                (vec![(5, json!([e])), (7, bool_text())], bare()),
                (vec![(5, json!([e])), (7, json!([{"PutRequest": {}}]))], bare()),
                (vec![(5, json!([e])), (7, json!([{"DeleteRequest": {}}]))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"M": null})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"S": "a", "X": null})))], bare()),
                (vec![(5, json!([e])), (7, put_x(json!({"NULL": null})))], bare()),
                (vec![(5, json!([e])), (7, json!([{"PutRequest": null}]))], quoted()),
                (vec![(5, json!([e])), (7, json!([{"DeleteRequest": null}]))], quoted()),
                (vec![(AHEAD, json!({"ReturnConsumedCapacity": null})), (5, json!([e]))], quoted()),
                (vec![(AHEAD, json!({"ReturnItemCollectionMetrics": null})), (5, json!([e]))], quoted()),
                (vec![(AHEAD, json!({"X": null})), (5, json!([e]))], quoted()),
                (
                    vec![(5, json!([e])), (7, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}, "X": null}}]))],
                    quoted(),
                ),
                (
                    vec![(5, json!([e])), (7, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}, "DeleteRequest": {"Key": {"pk": {"S": "a"}}}}]))],
                    quoted(),
                ),
                (vec![(5, json!([e])), (7, put_x(json!({"NULL": false})))], quoted()),
            ]
            .map(|(odd, expected)| (bw, 26, odd, expected))
        };
        let failed: Vec<String> = cases
            .into_iter()
            .chain(beside(json!([])))
            .chain(beside(json!([null])))
            .enumerate()
            .filter_map(|(row, (op, n, odd, expected))| {
                let got = match check(op, &body(op, n, &odd)) {
                    Ok(()) => ok(),
                    // A row that gives the text of its SerializationException
                    // checks the text.
                    Err(DynamoDbError::SerializationException(m)) if expected != ser() => m,
                    Err(DynamoDbError::SerializationException(_)) => ser(),
                    Err(DynamoDbError::ValidationException(m)) => m,
                    Err(other) => format!("{other:?}"),
                };
                (got != expected).then(|| format!("row {row}: {got}"))
            })
            .collect();
        assert!(failed.is_empty(), "{}", failed.join("\n"));
        assert!(check("TransactWriteItems", &json!({})).is_ok());
        assert!(check("Query", &transact("TransactGetItems", 101)).is_ok());
    }
}
