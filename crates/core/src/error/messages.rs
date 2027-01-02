// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Error message templates captured from real `DynamoDB`.
//! These are the exact messages `DynamoDB` returns — tenet 4 (errors are contracts).

use crate::validation::table_name_length::{PATTERN_CLAUSE, TOO_LONG, TOO_SHORT};

/// Format a single validation constraint error in `DynamoDB`'s exact format.
#[must_use]
pub fn validation_error(value: &str, field: &str, constraint: &str) -> String {
    format!(
        "1 validation error detected: Value '{value}' at '{field}' failed to satisfy constraint: {constraint}"
    )
}

/// Format multiple validation constraint errors in `DynamoDB`'s exact format.
#[must_use]
pub fn validation_errors(errors: &[(&str, &str, &str)]) -> String {
    let details: Vec<String> = errors
        .iter()
        .map(|(value, field, constraint)| {
            format!("Value '{value}' at '{field}' failed to satisfy constraint: {constraint}")
        })
        .collect();
    validation_errors_detected(&details)
}

/// The service's envelope for one or more constraint clauses: `N validation
/// error(s) detected: ` and the clauses joined by `; `.
#[must_use]
pub fn validation_errors_detected(clauses: &[String]) -> String {
    let count = clauses.len();
    format!(
        "{count} validation error{} detected: {}",
        if count == 1 { "" } else { "s" },
        clauses.join("; ")
    )
}

/// The service's answer to a `StreamArn` that is not a stream ARN of the
/// right shape (`DescribeStream` and `GetShardIterator`, measured 2026-10-23,
/// us-east-1), and to a `DescribeStream` or `GetShardIterator` whose
/// `StreamArn` is absent, null or empty (measured 2026-11-23 and 2026-12-18).
/// The server checks the shape before authorization; the handlers check the
/// presence.
pub const INVALID_STREAM_ARN: &str = "Invalid StreamArn";

/// The service's answer to a `GetRecords` whose `ShardIterator` is absent or
/// null (measured 2026-12-18, us-east-1). An empty one is `Invalid
/// ShardIterator`.
pub const MISSING_SHARD_ITERATOR: &str = "Invalid ShardIterator: Missing ShardIterator";

/// The sentence that starts, or is, the service's refusal of a Query or Scan
/// `ExclusiveStartKey`.
pub const INVALID_START_KEY: &str = "The provided starting key is invalid";

/// The service's answer to a `Query` key condition it cannot serve, such as
/// `pk > :x` on a key schema whose only HASH attribute is `pk`.
pub const QUERY_KEY_CONDITION_NOT_SUPPORTED: &str = "Query key condition not supported";

/// The service's answer to a `Query` key condition with no condition on
/// `attribute`, a key attribute the query needs.
#[must_use]
pub fn missed_key_schema_element(attribute: &str) -> String {
    format!("Query condition missed key schema element: {attribute}")
}

/// The service's answer to a `Query` clause outside a one-HASH key schema: it
/// names the RANGE attribute, or the HASH attribute when there is none.
#[must_use]
pub fn missed_range_element(key_schema: &[crate::types::KeySchemaElement]) -> String {
    let range = key_schema
        .iter()
        .find(|ks| ks.key_type == crate::types::KeyType::Range);
    missed_key_schema_element(
        range
            .or_else(|| key_schema.first())
            .map_or("", |ks| ks.attribute_name.as_str()),
    )
}

/// The service's answer to a `Query` key condition of `conditions` clauses on
/// a key schema of `key_attributes` attributes, when there are more clauses.
#[must_use]
pub fn query_conditions_exceed_key_attributes(conditions: usize, key_attributes: usize) -> String {
    format!(
        "The number of query conditions ({conditions}) exceeds the number of key attributes \
         defined in the schema ({key_attributes})"
    )
}

/// The service's answer to a `Query` key condition on a key schema with
/// several key attributes when the HASH attributes in `attributes` have no
/// equality condition.
#[must_use]
pub fn hash_attributes_without_equality(attributes: &[&str]) -> String {
    format!(
        "HASH key attributes {} must have equality conditions specified in the query",
        attributes.join(", ")
    )
}

/// Keys for error message templates. Compile-time checked — no stringly-typed lookups.
#[derive(Debug, Clone, Copy)]
pub enum ErrorMessageKey {
    TableNameTooShort,
    TableNameTooLong,
    TableNameNull,
    TableNameEmpty,
    TableNameInvalidChars,
    TableNotFound,
    TableAlreadyExists,
    TableInUse,
    /// A control-plane change refused because the table is `DELETING`.
    /// Measured on the service 2026-10-24 for a second `DeleteTable` and for
    /// `UpdateTable` during the window, and 2026-11-30 for a second
    /// `DeleteTable`.
    TableBeingDeleted,
    /// An `UpdateTable` or a second `CreateTable` of the name, refused because
    /// `CreateTable` is still creating the table. Measured on the service
    /// 2026-12-18, twice each.
    TableBeingCreated,
    /// `DescribeTimeToLive` refused because the table is in the state
    /// `args[0]`, `DELETING` or `CREATING`. Measured on the service for
    /// `DELETING` on 2026-10-25 on three tables, every call inside the window,
    /// and for `CREATING` on 2026-10-26, five calls, each while `DescribeTable`
    /// read `CREATING`.
    DescribeTtlInState,
    /// An `UpdateTimeToLive` that would change the TTL of table `args[0]`,
    /// refused because the table is `DELETING`. The sentence differs from
    /// [`Self::TableBeingDeleted`]: the name sits inside it. Measured on the
    /// service 2026-12-28, six windows.
    TtlTableBeingDeleted,
    MissingKeySchema,
    KeySchemaTooMany,
    KeySchemaFirstNotHash,
    AttrDefNotInKey,
    /// An empty `GlobalSecondaryIndexes` or `LocalSecondaryIndexes` list in
    /// `CreateTable`. `args[0]` is the member (measured 2026-11-14).
    IndexListEmpty,
}

/// Build an error message from a key and arguments.
///
/// # Panics
/// Panics if a variant that requires arguments is called with an empty `args` slice.
/// This is a programming error — all call sites must provide the required arguments.
#[must_use]
pub fn error_message(key: ErrorMessageKey, args: &[&str]) -> String {
    match key {
        ErrorMessageKey::TableNameTooShort => validation_error(args[0], "tableName", TOO_SHORT),
        ErrorMessageKey::TableNameTooLong => validation_error(args[0], "tableName", TOO_LONG),
        ErrorMessageKey::TableNameNull => {
            "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: Member must not be null".to_owned()
        }
        ErrorMessageKey::TableNameEmpty => {
            "1 validation error detected: Value '' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned()
        }
        ErrorMessageKey::TableNameInvalidChars => {
            validation_error(args[0], "tableName", PATTERN_CLAUSE)
        }
        ErrorMessageKey::TableNotFound => {
            "Requested resource not found".to_owned()
        }
        ErrorMessageKey::TableAlreadyExists => {
            format!("Table already exists: {}", args[0])
        }
        ErrorMessageKey::TableInUse => {
            format!("Table is being created, updated, or deleted: {}", args[0])
        }
        ErrorMessageKey::TableBeingDeleted => {
            format!(
                "Attempt to change a resource which is still in use: Table is being deleted: {}",
                args[0]
            )
        }
        ErrorMessageKey::TableBeingCreated => {
            format!(
                "Attempt to change a resource which is still in use: Table is being created: {}",
                args[0]
            )
        }
        ErrorMessageKey::TtlTableBeingDeleted => {
            format!(
                "Attempt to change a resource which is still in use: Table {} is being deleted",
                args[0]
            )
        }
        ErrorMessageKey::DescribeTtlInState => {
            format!(
                "Cannot describe time to live while table is in {0} state: \
                 Current table state is {0}",
                args[0]
            )
        }
        ErrorMessageKey::MissingKeySchema => {
            "1 validation error detected: Value null at 'keySchema' failed to satisfy constraint: \
             Member must not be null"
                .to_owned()
        }
        ErrorMessageKey::IndexListEmpty => {
            format!(
                "One or more parameter values were invalid: List of {} is empty",
                args[0]
            )
        }
        ErrorMessageKey::KeySchemaTooMany => {
            "Too many KeySchema attributes defined for table".to_owned()
        }
        ErrorMessageKey::KeySchemaFirstNotHash => {
            "First KeySchemaElement is not a HASH type".to_owned()
        }
        ErrorMessageKey::AttrDefNotInKey => {
            format!(
                "Number of attributes in KeySchema does not exactly match number of attributes defined in AttributeDefinitions: {}",
                args[0]
            )
        }
    }
}
