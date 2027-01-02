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
//! [`check_batch_counts`], or [`check_batch_get_tables`] for a `BatchGetItem`,
//! on the raw body ([`raw_checks`]) and [`check_transact_count`], so they
//! apply the checks in one order and return the same text. So a
//! `BatchGetItem` table value with no `Keys` is refused before authorization
//! too, because the service names it in the same refusal as the count faults
//! of the request and does not count the keys of all tables then (measured
//! 2026-12-07). The service's answer to a principal with no policy is not
//! measured.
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
    EMPTY_ATTRIBUTE_VALUE, MULTI_ATTRIBUTE_VALUE, NULL_SET_MEMBER, decode_member,
    decode_padded_base64, is_base64_refusal, read_request,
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

/// The constraint a string or list longer than `max` fails.
fn at_most(max: usize) -> String {
    format!("Member must have length less than or equal to {max}")
}

/// The constraint a value of 1 to `max` code points fails, if any. The
/// `TransactWriteItems` token check, the PartiQL request checks and the
/// `KMSMasterKeyId` check of `CreateTable` share it.
pub(crate) fn length_constraint(value: &str, max: usize) -> Option<String> {
    let length = value.chars().count();
    if length == 0 {
        Some(AT_LEAST_ONE.to_owned())
    } else if length > max {
        Some(at_most(max))
    } else {
        None
    }
}

/// The constraint a transaction of `count` items fails, if any.
pub(crate) fn transact_count_constraint(count: usize) -> Option<&'static str> {
    if count == 0 {
        Some(AT_LEAST_ONE)
    } else if count > MAX_TRANSACT_ITEMS {
        Some("Member must have length less than or equal to 100")
    } else {
        None
    }
}

/// Check the item count of a transaction. The service names `TransactItems`
/// with no value for both bounds and both operations (measured 2026-12-24).
///
/// # Errors
///
/// `ValidationException` when `count` is 0 or above [`MAX_TRANSACT_ITEMS`].
pub(crate) fn check_transact_count(count: usize) -> Result<(), DynamoDbError> {
    match transact_count_constraint(count) {
        Some(constraint) => Err(validation_refusal(vec![format!(
            "Value at 'TransactItems' failed to satisfy constraint: {constraint}"
        )])),
        None => Ok(()),
    }
}

/// The request map of a batch as a validation message quotes it: each of the
/// `tables` in name order, with the text that `value` gives for its count.
/// The service quotes every table in an order of its own and prints each
/// value with its fields, or as object hashes on some sends (measured
/// 2026-11-25, 2026-12-02 and 2026-12-07), so the tables match and the text
/// of each value does not.
fn quoted_map(tables: &[(&str, Option<usize>)], value: fn(Option<usize>) -> String) -> String {
    let mut tables = tables.to_vec();
    tables.sort_unstable_by_key(|&(table_name, _)| table_name);
    let map = tables
        .iter()
        .map(|&(t, n)| format!("{t}={}", value(n)))
        .collect::<Vec<_>>()
        .join(", ");
    format!("{{{map}}}")
}

/// The constraint of a `BatchWriteItem` table with no request or more than
/// 25, in the service's text (measured 2026-10-21 and 2026-12-02).
const MAP_VALUE: &str = "Map value must satisfy constraint: [Member must have length less than or equal to 25, Member must have length greater than or equal to 1]";

/// The refusal of a `BatchWriteItem` whose `tables` fail `constraints`, one
/// clause at `requestItems` for each, which quotes the whole request map with
/// each request as its type name, so the count of requests matches
/// (measured 2026-11-25 and 2026-12-02).
fn quoted_refusal(tables: &[(&str, Option<usize>)], constraints: &[&str]) -> DynamoDbError {
    let requests =
        |n: Option<usize>| format!("[{}]", vec!["WriteRequest"; n.unwrap_or(0)].join(", "));
    let map = quoted_map(tables, requests);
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
    let too_many = at_most(limit);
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
/// most [`MAX_PARTS`] clauses, with [`Found`]. It quotes a key list as `Key`
/// for each key and the request map as each table name with
/// `KeysAndAttributes`, where the service prints its own objects.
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
    let too_many = at_most(MAX_BATCH_GET_KEYS);
    let mut found = Found::default();
    if tables.len() > MAX_BATCH_GET_KEYS {
        let map = quoted_map(tables, |_| "KeysAndAttributes".to_owned());
        found.add(&map, "requestItems", &too_many);
    }
    let mut sorted = tables.to_vec();
    sorted.sort_unstable_by_key(|&(table, _)| table);
    let mut missing = missing.to_vec();
    missing.sort_unstable();
    for (table, keys) in sorted {
        // A refusal lists the first `MAX_PARTS` faults, so the clauses after
        // them are not written.
        if found.0.len() == MAX_PARTS {
            break;
        }
        let path = format!("requestItems.{table}.member.keys");
        if missing.binary_search(&table).is_ok() {
            found.null(&path);
        } else if keys == Some(0) {
            found.add("[]", &path, AT_LEAST_ONE);
        } else if let Some(n) = keys.filter(|&n| n > MAX_BATCH_GET_KEYS) {
            found.add(
                &format!("[{}]", vec!["Key"; n].join(", ")),
                &path,
                &too_many,
            );
        }
    }
    found.into_result()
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
/// operation's limits, or a `BatchGetItem` table value with no `Keys`,
/// reading them from the raw request body.
///
/// Runs [`check_batch_get_tables`] for a `BatchGetItem`,
/// [`check_batch_counts`] for a `BatchWriteItem` and [`check_transact_count`]
/// for a transaction, the checks the handlers run on the parsed request.
/// [`check_batch_get_tables`] names each table value with no `Keys` or a null
/// one in the same refusal as the count faults. A batch that these checks
/// refuse and that holds a value of another JSON type or a `B` text the
/// service does not decode gets a `SerializationException` instead, as
/// `type_fault` says. A batch within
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
            if let Some(items) = body.get("TransactItems").and_then(Value::as_array) {
                check_transact_count(items.len())?;
            }
        }
        "BatchGetItem" | "BatchWriteItem" => {
            let (bounds, total) = raw_checks(operation, body);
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

/// [`check_batch_counts`], or [`check_batch_get_tables`] for a `BatchGetItem`,
/// and [`check_batch_total`] of a raw batch `body`, each on its own: the count
/// of an entry of `RequestItems` is the length of its `Keys` (`BatchGetItem`)
/// or of its list (`BatchWriteItem`), or `None` when that is not an array.
/// Both pass when `RequestItems` is not an object.
pub(crate) fn raw_checks(
    operation: &str,
    body: &Value,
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
    let bounds = if operation == "BatchGetItem" {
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
    (bounds, total)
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
/// `B` text with no message. With no such fault, the bounds or the count
/// answer a `B` text refused with no message, and two type descriptors in a
/// `BatchWriteItem` (#2406). Any other fault keeps its text.
pub(crate) fn over_total(
    operation: &str,
    fault: DynamoDbError,
    bounds: &Result<(), DynamoDbError>,
    count: &DynamoDbError,
    reread: Option<String>,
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
        _ => fault,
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
#[path = "request_limits_tests.rs"]
mod tests;
