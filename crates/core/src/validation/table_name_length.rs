// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A table name of a bad length, in the operations that look a table up by
//! it. These checks take the deployment's `[limits]` bounds, 3 to 255
//! characters by default, as [`validate_table_name`] does.
//!
//! The service refuses such a name with `ValidationException` before the
//! lookup, and answers a member of the wrong JSON type ahead of it: `GetItem`,
//! `BatchGetItem`, `BatchWriteItem` and `TransactWriteItems` answered
//! `SerializationException` for a short name beside a member of the wrong
//! type (measured 2026-11-18). So the handlers run these checks after the
//! request is read and before the first lookup. `GetItem`, `PutItem`,
//! `UpdateItem` and `DeleteItem` run them after a walk of the body for a value
//! of the wrong JSON type and before the rest of their checks (measured
//! 2026-12-24). A name outside the pattern is
//! refused earlier, before authorization, by the server's table name gate,
//! which writes its length clauses with [`length_clause`] and the service's
//! bounds.
//!
//! An empty name gets the clause of the `TableName` member's lower bound,
//! 1, at the member as the request names it (see below). In
//! `TransactWriteItems`, `BatchGetItem` and `BatchWriteItem` it comes ahead of
//! every other fault of the request's names, its enum members, an unresolved
//! projection placeholder and a mixed projection, and is listed with the
//! names over 1024 characters, table ARNs included, and each empty
//! `BatchGetItem` `AttributesToGet` (measured 2026-12-24 and 2026-12-31). In
//! the batch operations it comes after a value the handler's typed read
//! refuses (see `extenddb_engine::is_serialization_fault`).
//! The other operations still look an empty name up (#2740), except `GetItem`,
//! `PutItem`, `UpdateItem`, `DeleteItem` and `TransactGetItems`.
//!
//! Ahead of those bounds the service checks the bound of the `TableName`
//! member, which also takes a table ARN: 1024 characters at most. A name over
//! it gets that clause, with no value quoted, at the member as the request
//! names it: `TableName`, `RequestItems.<key>` in `BatchGetItem`, and
//! `TransactItems.<n>.member.<Op>.TableName` with `n` counted from 0.
//! `BatchWriteItem` gives the map-key sentence with the member's list. The
//! clause comes alone, ahead of a name of 2 characters, a name outside the
//! pattern and an ARN that the ARN rules refuse (measured 2026-12-03), except
//! in the older form of a body, where it is listed with the enum faults
//! (measured 2026-12-31). These checks give it to a name that does not start
//! with `arn:`, and in `TransactGetItems` to a table ARN as well (measured
//! 2026-12-24). A deployment
//! whose maximum is above 1024 can create longer names, so for it the bound
//! is that maximum.
//!
//! A table ARN names its table after `table/`. The service refuses a table
//! name shorter than 3 or longer than 255 there with the clauses of
//! [`arn_length_clause`], whatever the deployment's bounds (measured
//! 2026-11-20). In `BatchGetItem`, `BatchWriteItem`, `TransactWriteItems`,
//! `Query` and `Scan` these checks give those clauses, after the counts of keys
//! and write requests, the `ClientRequestToken`, the single-account rule and a
//! `Limit` of 0, which the service answers first (measured in the review of
//! 2026-12-14). The server's table name gate gives them before authorization
//! in the other operations, and for an ARN of another account or a table name
//! outside the pattern. In `TransactGetItems` the gate gives them for every
//! ARN, and the bare names of a bad length come ahead of the single-account
//! rule (measured 2026-12-30).

use crate::error::{
    DynamoDbError, validation_error, validation_errors, validation_errors_detected,
};
use crate::limits::LimitsConfig;
use crate::types::TransactWriteItem;

use super::validate_table_name;

/// The constraint list of a `RequestItems` key that is not a table name the
/// service accepts (measured 2026-10-24 for a key outside the pattern and
/// 2026-11-18 for a key of a bad length).
pub const MAP_KEYS_NAME: &str = "Map keys must satisfy constraint: \
    [Member must have length less than or equal to 255, \
    Member must have length greater than or equal to 3, \
    Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";

/// The clause of a table name under the minimum length. It names the
/// service's minimum, 3, whatever the deployment's is, as the sentence of
/// [`validate_table_name`] does.
pub const TOO_SHORT: &str = "Member must have length greater than or equal to 3";

/// The clause of a table name over the maximum length, which names the
/// service's maximum, 255, in the same way.
pub const TOO_LONG: &str = "Member must have length less than or equal to 255";

/// The clause of a name outside the table name pattern.
pub const PATTERN_CLAUSE: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

/// The bound of the `TableName` member, in characters (code points), as the
/// checks of this module count it. The older form of `PutItem`, `UpdateItem`
/// and `DeleteItem` counts it in code points in its list of member faults.
/// When every member passes, that form counts it in UTF-16 code units
/// (measured 2026-12-17).
pub const MEMBER_MAX: usize = 1024;

/// The clauses of the `TableName` member's bounds.
pub const MEMBER_TOO_SHORT: &str = "Member must have length greater than or equal to 1";
pub const MEMBER_TOO_LONG: &str = "Member must have length less than or equal to 1024";

/// The constraint list of a `BatchWriteItem` `RequestItems` key over the
/// member's bound (measured 2026-12-03).
const MAP_KEYS_MEMBER: &str = "Map keys must satisfy constraint: \
    [Member must have length less than or equal to 1024, \
    Member must have length greater than or equal to 1]";

/// The `RequestItems` map-key constraint list for a key that is an ARN.
pub const MAP_KEYS_ARN: &str = "Map keys must satisfy constraint: \
    [Valid resource name or resource arn must be given. Valid resource arn format is \
    'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
    where Resource name must have length less than or equal to 255, \
    Resource name must have length greater than or equal to 3, \
    Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";

/// The clauses of a table ARN whose table name is shorter than 3, the empty
/// one included, or longer than 255 (measured 2026-11-20).
const ARN_TOO_SHORT: &str = "Table name of ARN must have length greater than or equal to 3";
const ARN_TOO_LONG: &str = "Table name of ARN must have length less than or equal to 255";

/// The clause of a table ARN whose table name fails the pattern.
pub const ARN_PATTERN_CLAUSE: &str =
    "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

/// The clause of a table ARN whose table name `table`, the part after
/// `table/`, has a length outside 3 to 255, or `None` for one within them.
/// With `utf16` the length is in UTF-16 code units, as the control-plane
/// operations count it, and otherwise in UTF-8 bytes, as the item operations
/// count it (measured 2026-11-20).
#[must_use]
pub fn arn_length_clause(table: &str, utf16: bool) -> Option<&'static str> {
    let length = if utf16 {
        table.encode_utf16().count()
    } else {
        table.len()
    };
    match length {
        3..=255 => None,
        ..3 => Some(ARN_TOO_SHORT),
        _ => Some(ARN_TOO_LONG),
    }
}

/// [`arn_length_clause`] in UTF-8 bytes for `name` when it is a table ARN:
/// five fields and a resource `table/<table name>` with no other `/`. Any
/// other value gets `None`.
fn item_arn_length_clause(name: &str) -> Option<&'static str> {
    let table = crate::arn::fields(name)?.resource.strip_prefix("table/")?;
    if table.contains('/') {
        return None;
    }
    arn_length_clause(table, false)
}

/// The `tableName` fault of a `Query` or `Scan` table ARN whose table name
/// has a bad length, which the service answers after `Limit`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the length clause.
pub fn validate_table_arn_length(name: &str) -> Result<(), DynamoDbError> {
    match item_arn_length_clause(name) {
        Some(clause) => Err(DynamoDbError::ValidationException(validation_error(
            name,
            "tableName",
            clause,
        ))),
        None => Ok(()),
    }
}

/// The length clause a table name fails under the bounds `(min, max)`, in
/// characters, or `None` for a name within them.
#[must_use]
pub fn length_clause(name: &str, bounds: (usize, usize)) -> Option<&'static str> {
    count_clause(name.chars().count(), bounds)
}

/// [`length_clause`] for a name `count` units long, for an operation that
/// counts a name in a unit other than characters.
#[must_use]
pub fn count_clause(count: usize, (min, max): (usize, usize)) -> Option<&'static str> {
    match count {
        n if n < min => Some(TOO_SHORT),
        n if n > max => Some(TOO_LONG),
        _ => None,
    }
}

/// The deployment's table name bounds `(min, max)`: the `[limits]` values
/// `min_table_name_length` and `max_table_name_length`, 3 and 255 by default.
#[must_use]
pub fn table_name_bounds(limits: &LimitsConfig) -> (usize, usize) {
    (limits.min_table_name_length, limits.max_table_name_length)
}

/// Where the service reports the table name of a `TransactItems` action:
/// `transactItems.<n>.member.<op>.tableName`, with `n` counted from 1 and the
/// action's member name (`ConditionCheck`) in lower camel case.
#[must_use]
pub fn transact_name_location(index: usize, member: &str) -> String {
    let mut chars = member.chars();
    let op = match chars.next() {
        Some(first) => first.to_ascii_lowercase().to_string() + chars.as_str(),
        None => String::new(),
    };
    format!("transactItems.{}.member.{op}.tableName", index + 1)
}

/// A name over the bound of the `TableName` member and over the
/// deployment's maximum `max`, so that a name the deployment can create is
/// never refused for it. A table ARN is left to the code after these checks.
fn over_member_bound(name: &str, max: usize) -> bool {
    !name.starts_with("arn:") && name.chars().count() > MEMBER_MAX.max(max)
}

/// The clause of the `TableName` member's bounds that `name` fails: the
/// lower bound for an empty name, the upper for one over
/// [`over_member_bound`]. With `arns`, a table ARN over the bound gets the
/// upper bound too, as the service lists one beside an empty name (measured
/// 2026-12-24). Alone, such an ARN is left to the code after these checks
/// (#2768).
fn member_bound_clause(name: &str, max: usize, arns: bool) -> Option<&'static str> {
    if name.is_empty() {
        Some(MEMBER_TOO_SHORT)
    } else if over_member_bound(name, max) || (arns && name.chars().count() > MEMBER_MAX.max(max)) {
        Some(MEMBER_TOO_LONG)
    } else {
        None
    }
}

/// The most member bound clauses one message lists. The service lists 10,
/// in an order that varies, and counts only those: 11 empty names, and an
/// empty name beside 11 names over 1024 characters, each got `10 validation
/// errors detected` (measured 2026-12-24).
const MAX_MEMBER_CLAUSES: usize = 10;

/// The `RequestItems` keys outside the `TableName` member's bounds, when one
/// of them is empty: one `Value at 'RequestItems.<key>'` clause for each, a
/// table ARN over 1024 characters included, at most [`MAX_MEMBER_CLAUSES`],
/// the keys sorted, in `BatchGetItem` and `BatchWriteItem` alike. Each entry
/// is `(key, empty AttributesToGet)`: a `BatchGetItem` entry with an empty
/// `AttributesToGet` also gets `Value at 'RequestItems.<key>.member.AttributesToGet'`
/// with the list's lower bound, after its key's clause. The service listed
/// the entries in another order from one request to the next in both
/// operations (measured 2026-12-24 and 2026-12-31). With no empty key it
/// passes, and [`validate_request_items_keys`] answers.
///
/// # Errors
///
/// `ValidationException` listing each such key and list.
pub fn check_request_items_member_bound<'a>(
    entries: impl IntoIterator<Item = (&'a String, bool)>,
    max: usize,
) -> Result<(), DynamoDbError> {
    let mut entries: Vec<(&str, bool)> = entries
        .into_iter()
        .map(|(k, empty_list)| (k.as_str(), empty_list))
        .collect();
    if !entries.iter().any(|(k, _)| k.is_empty()) {
        return Ok(());
    }
    entries.sort_unstable();
    Err(member_error(entries.into_iter().flat_map(
        |(k, empty_list)| {
            let key = member_bound_clause(k, max, true).map(|c| (format!("RequestItems.{k}"), c));
            let list = empty_list.then(|| {
                (
                    format!("RequestItems.{k}.member.AttributesToGet"),
                    MEMBER_TOO_SHORT,
                )
            });
            key.into_iter().chain(list)
        },
    )))
}

/// The service's message for members outside the `TableName` member's
/// bounds: one `Value at '<location>'` clause for each, with no value quoted.
fn member_error(clauses: impl IntoIterator<Item = (String, &'static str)>) -> DynamoDbError {
    let clauses: Vec<String> = clauses
        .into_iter()
        .map(|(location, constraint)| {
            format!("Value at '{location}' failed to satisfy constraint: {constraint}")
        })
        .take(MAX_MEMBER_CLAUSES)
        .collect();
    DynamoDbError::ValidationException(validation_errors_detected(&clauses))
}

/// The table name check `GetItem`, `PutItem`, `UpdateItem` and `DeleteItem`
/// run before the lookup. The service answers an empty name and a name over
/// 1024 characters in each with `Value at 'TableName'` and the member's bound
/// (measured 2026-11-18, 2026-12-03 and 2026-12-31), unless it reads the body
/// in its older form. Any other name gets the answer of
/// [`validate_table_name`].
///
/// # Errors
///
/// `ValidationException` for a name outside the member's bounds or one that
/// [`validate_table_name`] refuses.
pub fn validate_item_table_name(name: &str, limits: &LimitsConfig) -> Result<(), DynamoDbError> {
    let constraint = if name.is_empty() {
        MEMBER_TOO_SHORT
    } else if over_member_bound(name, limits.max_table_name_length) {
        MEMBER_TOO_LONG
    } else {
        return validate_table_name(name, limits);
    };
    Err(member_error([("TableName".to_owned(), constraint)]))
}

/// A `RequestItems` key of a bad length in `operation`, `BatchGetItem` or
/// `BatchWriteItem`. A key over 1024 characters gets the member's bound (see
/// the module comment); any other gets the map-key sentence at
/// `requestItems`. Where the service quotes its rendering of the whole map in
/// `Value '...'`, this renders the key alone, as the server's table name gate
/// does for a key outside the pattern. A table ARN whose table name has a bad
/// length gets the sentence with [`MAP_KEYS_ARN`] (see the module comment).
/// An empty key gets the answer of [`check_request_items_member_bound`]
/// first.
///
/// # Errors
///
/// `ValidationException`. The keys come from a `HashMap`, whose order
/// changes from one request to the next, so they are taken in sorted order:
/// a sentence that quotes one key quotes the smallest, and `BatchGetItem`
/// lists the keys over 1024 characters sorted, where the service listed two
/// of them in either order.
pub fn validate_request_items_keys<'a>(
    operation: &str,
    keys: impl IntoIterator<Item = &'a String>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let keys: Vec<&String> = keys.into_iter().collect();
    check_request_items_member_bound(
        keys.iter().map(|k| (*k, false)),
        limits.max_table_name_length,
    )?;
    let mut keys: Vec<&str> = keys.into_iter().map(String::as_str).collect();
    keys.sort_unstable();
    let over: Vec<&str> = keys
        .iter()
        .copied()
        .filter(|k| over_member_bound(k, limits.max_table_name_length))
        .collect();
    if let Some(key) = over.first() {
        return Err(if operation == "BatchWriteItem" {
            DynamoDbError::ValidationException(validation_error(
                key,
                "requestItems",
                MAP_KEYS_MEMBER,
            ))
        } else {
            member_error(
                over.iter()
                    .map(|k| (format!("RequestItems.{k}"), MEMBER_TOO_LONG)),
            )
        });
    }
    let bounds = table_name_bounds(limits);
    let refused = keys.iter().find_map(|key| {
        let constraint = if key.starts_with("arn:") {
            item_arn_length_clause(key).map(|_| MAP_KEYS_ARN)
        } else {
            length_clause(key, bounds).map(|_| MAP_KEYS_NAME)
        };
        Some((*key, constraint?))
    });
    if let Some((key, constraint)) = refused {
        return Err(DynamoDbError::ValidationException(validation_error(
            key,
            "requestItems",
            constraint,
        )));
    }
    Ok(())
}

/// The `TransactItems` names that are empty or over 1024 characters and over
/// the deployment's maximum `max`, each `(action index, member, name)` with
/// the member as the request writes it (`Put`), in the order given, at
/// `TransactItems.<n>.member.<Op>.TableName`. The service lists them alone,
/// ahead of every other name fault of the request, at most
/// [`MAX_MEMBER_CLAUSES`] (see the module comment). When a name is empty, a
/// table ARN over 1024 characters is listed too.
///
/// # Errors
///
/// `ValidationException` listing each such name.
pub fn check_transact_member_bound<'a>(
    names: impl IntoIterator<Item = (usize, &'a str, &'a str)>,
    max: usize,
) -> Result<(), DynamoDbError> {
    let names: Vec<(usize, &str, &str)> = names.into_iter().collect();
    let arns = names.iter().any(|(_, _, name)| name.is_empty());
    let over: Vec<(String, &str)> = names
        .into_iter()
        .filter_map(|(i, member, name)| {
            Some((
                format!("TransactItems.{i}.member.{member}.TableName"),
                member_bound_clause(name, max, arns)?,
            ))
        })
        .collect();
    if over.is_empty() {
        return Ok(());
    }
    Err(member_error(over))
}

/// The `TransactGetItems` names outside the bounds of the `TableName` member,
/// each `(Get index, name)` in request order: every empty one and every one
/// over 1024 characters and over the deployment's maximum `max`, a table ARN
/// included, at `TransactItems.<n>.member.Get.TableName` with `n` counted
/// from 0. The service lists them alone, ahead of every other name fault of
/// the request, and lists the first 10 of them (measured 2026-12-24).
///
/// # Errors
///
/// `ValidationException` listing each such name, up to 10.
pub fn check_transact_get_member_bounds<'a>(
    names: impl IntoIterator<Item = (usize, &'a str)>,
    max: usize,
) -> Result<(), DynamoDbError> {
    let clauses: Vec<(String, &'static str)> = names
        .into_iter()
        .filter_map(|(i, name)| {
            let clause = if name.is_empty() {
                MEMBER_TOO_SHORT
            } else if name.chars().count() > MEMBER_MAX.max(max) {
                MEMBER_TOO_LONG
            } else {
                return None;
            };
            Some((format!("TransactItems.{i}.member.Get.TableName"), clause))
        })
        .take(10)
        .collect();
    if clauses.is_empty() {
        return Ok(());
    }
    Err(member_error(clauses))
}

/// The table names of a bad length in the Gets of a `TransactGetItems`
/// request, given in request order, with the deployment's bounds: the names
/// of [`check_transact_get_member_bounds`], or else every Get's length fault
/// in one message (measured 2026-12-24). A table ARN takes the fault of its
/// table name's length. The service answers them ahead of the projection and
/// key checks.
///
/// # Errors
///
/// `ValidationException` listing each such name.
pub fn validate_transact_get_names(
    names: &[&str],
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    check_transact_get_member_bounds(
        names.iter().copied().enumerate(),
        limits.max_table_name_length,
    )?;
    let bounds = table_name_bounds(limits);
    let located: Vec<(&str, String, &str)> = names
        .iter()
        .enumerate()
        .filter_map(|(i, &name)| {
            let clause = if name.starts_with("arn:") {
                item_arn_length_clause(name)
            } else {
                length_clause(name, bounds)
            };
            Some((name, transact_name_location(i, "Get"), clause?))
        })
        .collect();
    if located.is_empty() {
        return Ok(());
    }
    let faults: Vec<(&str, &str, &str)> = located
        .iter()
        .map(|(name, location, clause)| (*name, location.as_str(), *clause))
        .collect();
    Err(DynamoDbError::ValidationException(validation_errors(
        &faults,
    )))
}

/// The order in which the service lists the members of one `TransactItems`
/// action in a message of member faults: `ConditionCheck`, `Delete`, `Put`,
/// `Update`, for empty names and for names over 1024 characters (measured
/// 2026-12-24 with two, three and four members in one action).
pub const TRANSACT_MEMBER_ORDER: [&str; 4] = ["ConditionCheck", "Delete", "Put", "Update"];

/// The clause of a `TransactItems` action that holds no operation, which the
/// service reports at `transactItems` with an empty value (measured
/// 2026-12-07).
const NO_OPERATION: &str =
    "TransactWriteRequest should contain Delete or Put or Update or ConditionCheck";

/// The table names of a bad length in the actions of a `TransactWriteItems`
/// request: the names over 1024 characters (see
/// [`check_transact_member_bound`]), then an action with no operation in any
/// place of the list (measured 2026-12-07), or else every action's fault of
/// the deployment's bounds in one message, in action order (measured
/// 2026-11-18). A table ARN takes the fault of its table name's length (see
/// the module comment) in the same message. An empty name is listed with
/// the names over 1024 characters.
///
/// # Errors
///
/// `ValidationException` listing each such name, or the service's sentence
/// for an action with no operation.
pub fn validate_transact_write_names(
    items: &[TransactWriteItem],
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    let mut names: Vec<(usize, &str, &str)> = Vec::new();
    let mut no_operation = false;
    for (i, item) in items.iter().enumerate() {
        // In the order of [`TRANSACT_MEMBER_ORDER`].
        let members = [
            (
                "ConditionCheck",
                item.condition_check.as_ref().map(|o| &o.table_name),
            ),
            ("Delete", item.delete.as_ref().map(|o| &o.table_name)),
            ("Put", item.put.as_ref().map(|o| &o.table_name)),
            ("Update", item.update.as_ref().map(|o| &o.table_name)),
        ];
        no_operation |= members.iter().all(|(_, name)| name.is_none());
        for (member, name) in members {
            if let Some(name) = name {
                names.push((i, member, name));
            }
        }
    }
    check_transact_member_bound(names.iter().copied(), limits.max_table_name_length)?;
    if no_operation {
        return Err(DynamoDbError::ValidationException(validation_error(
            "",
            "transactItems",
            NO_OPERATION,
        )));
    }
    let bounds = table_name_bounds(limits);
    let located: Vec<(&str, String, &str)> = names
        .iter()
        .filter_map(|&(i, member, name)| {
            let clause = if name.starts_with("arn:") {
                item_arn_length_clause(name)
            } else {
                length_clause(name, bounds)
            };
            Some((name, transact_name_location(i, member), clause?))
        })
        .collect();
    if located.is_empty() {
        return Ok(());
    }
    let faults: Vec<(&str, &str, &str)> = located
        .iter()
        .map(|(name, location, clause)| (*name, location.as_str(), *clause))
        .collect();
    Err(DynamoDbError::ValidationException(validation_errors(
        &faults,
    )))
}

#[cfg(test)]
#[path = "table_name_length_tests.rs"]
mod tests;
