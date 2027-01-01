// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Operation dispatch and business logic for extenddb.
//!
//! This crate sits between the HTTP server and the storage layer. It validates
//! inputs, dispatches operations by name, and translates storage errors into
//! `DynamoDB`-format error responses.

#[macro_use]
mod fault_log;
mod attribute_updates;
// The store-backed backup subsystem depends on an S3/filesystem store,
// networking and background threads that have no wasm32 target, so it is
// compiled only off wasm, and there only with the `backup` feature (on by
// default). On wasm32 `dispatch` refuses its four operations with a
// ValidationException. A native build without the feature does not know
// them (`is_known_operation`) and answers them with an
// UnknownOperationException whose message names the feature. It compiles
// `backup_off` instead, whose `BackupRuntime` holds no store, so
// `OperationContext::backup` has the same type name and constructor with
// the feature on or off.
// `backup_requests` holds the backup and point-in-time recovery requests
// that read no store, and compiles on both targets with or without the
// feature.
#[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
mod backup;
#[cfg(all(not(feature = "backup"), not(target_arch = "wasm32")))]
mod backup_off;
#[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
pub use backup::{
    BackupRuntime, ConfiguredStore, HeldClaim, JobSettings, KillPoint, LOCAL_CHECK_TIMEOUT,
    OTHER_STORE, RESTORE_REGISTRATION_TIMEOUT, S3_CHECK_TIMEOUT, STORE_IDENTITY_KEY, Spool,
    StoreFence, StoreHealth, StoreHealthReport, StoreIdentityFile, StoreProblem, TARGET_NOT_EMPTY,
    check_configured_store, check_configured_store_read_only, check_restore_backup_arn,
    check_restore_override_kinds, maintenance, migrate_legacy, read_identity_bounded, reconciler,
    store_identity, store_maintenance, sync,
};
#[cfg(all(not(feature = "backup"), not(target_arch = "wasm32")))]
pub use backup_off::BackupRuntime;
mod backup_requests;
mod serialization_fault;
pub use backup_requests::{
    check_create_backup_member_types, check_restore_table_name, refuse_point_in_time_recovery,
};
pub use serialization_fault::is_serialization_fault;
mod batch_get_item;
mod batch_write_item;
pub mod capacity_helpers;
mod create_table;
mod decimal_digits;
#[cfg(test)]
mod deep_condition_tests;
mod delete_item;
mod delete_table;
mod describe_endpoints;
mod describe_limits;
mod describe_table;
mod expected;
pub use expected::{
    EXISTS_AND_OPERATOR, LIST_WITHOUT_OPERATOR, NO_VALUE_WITH_EXISTS_NULL,
    NO_VALUE_WITH_EXISTS_TRUE, VALUE_AND_LIST, VALUE_WITH_EXISTS_FALSE, older_form_expected_fault,
};
// The export file writer of `import_export`'s file I/O, which the WebAssembly
// build does not compile.
#[cfg(not(target_arch = "wasm32"))]
mod export_file;
mod expression_helpers;
mod get_item;
mod gsi_create_keys;
mod gsi_updates;
mod import_export;
// The filesystem helpers of import/export; the WebAssembly build has no
// filesystem, and `import_export` keeps its file I/O off that target.
#[cfg(not(target_arch = "wasm32"))]
mod import_export_io;
mod index_helpers;
mod index_name_length;
pub use index_name_length::{check_index_name_length, check_read_index_name};
#[cfg(test)]
mod index_read_stale_key_info_tests;
mod int32_member;
mod item_authorizer;
mod legacy_filter;
mod list_tables;
mod nested_enums;
mod older_form;
mod table_constraints;
pub use older_form::check_older_form_members;
#[cfg(feature = "partiql")]
mod partiql;
mod per_table_capacity;
mod pre_dispatch;
#[cfg(test)]
mod test_context;
pub use pre_dispatch::{KnownOperation, ParsedRequest, check_operation, parse_request};
// `private_fs` creates the private directories the filesystem-backed
// import/export use; it has no wasm32 consumer and uses unix/windows file
// APIs, so it is compiled only off wasm.
#[cfg(not(target_arch = "wasm32"))]
pub mod private_fs;
mod put_item;
mod query;
#[cfg(test)]
mod query_key_size_tests;
pub mod query_key_values;
mod read_helpers;
// The tests use the backup module's storage double, which compiles only
// with the `backup` feature.
#[cfg(all(test, feature = "backup", not(target_arch = "wasm32")))]
mod read_options_tests;
mod request_limits;
#[cfg(test)]
mod request_scope_log_tests;
mod scan;
pub mod scan_request;
mod search_vectors;
mod search_vectors_extended;
mod search_vectors_params;
#[cfg(test)]
mod service_error_log_tests;
mod single_item;
pub(crate) use single_item::check_single_item_table_name;
pub use single_item::{single_item_refusal, single_item_type_fault};
#[cfg(test)]
mod single_item_tests;
mod start_key;
pub mod stream_capture;
mod streams;
mod streams_iterator_params;
mod streams_sequence_number;
mod table_lifecycle;
mod table_limits;
mod tagging;
#[cfg(test)]
mod test_tracing;
mod transact_get_items;
mod transact_write_helpers;
mod transact_write_items;
mod transact_write_members;
mod ttl;
mod update_item;
mod update_table;
mod vector_gate;
mod warm_throughput;
mod write_read_prefix;
#[cfg(feature = "partiql")]
use partiql::PartiqlExecutor;

pub use batch_get_item::handle_batch_get_item;
pub use batch_write_item::handle_batch_write_item;
pub use create_table::handle_create_table;
pub use create_table::storage_err_to_dynamo;
pub use delete_item::handle_delete_item;
pub use delete_table::handle_delete_table;
pub use describe_endpoints::handle_describe_endpoints;
pub use describe_limits::handle_describe_limits;
pub use describe_table::handle_describe_table;
pub use get_item::handle_get_item;
pub use import_export::{check_import_table_name, handle_export_table, handle_import_table};
pub use item_authorizer::{ItemAccess, ItemAuthorization, ItemAuthorizer};
pub use list_tables::handle_list_tables;
pub use put_item::handle_put_item;
pub use query::{handle_query, refuse_duplicate_key_condition};
pub use request_limits::check_request_item_counts;
pub use scan::handle_scan;
pub use search_vectors::{
    CheckedSearchVectors, check_search_vectors_request, handle_checked_search_vectors,
    handle_search_vectors,
};
#[cfg(all(feature = "search-inequality-filters", not(target_arch = "wasm32")))]
pub use search_vectors_extended::{install_search_filter_settings, search_filter_settings_changed};
pub use streams::{SHARD_ITERATOR_EXPIRED_MESSAGE, ShardIteratorClass, classify_shard_iterator};
pub use streams::{ShardIterator, decode_shard_iterator, encode_shard_iterator};
pub use streams::{
    get_records_iterator_fault, list_streams_member_error, list_streams_start_arn_in_bounds,
};
pub use streams::{
    handle_describe_stream, handle_get_records, handle_get_shard_iterator, handle_list_streams,
};
pub use tagging::{handle_list_tags_of_resource, handle_tag_resource, handle_untag_resource};
pub use transact_get_items::handle_transact_get_items;
pub use transact_write_items::handle_transact_write_items;
pub use transact_write_members::check_transact_write_members;
pub use ttl::{handle_describe_time_to_live, handle_update_time_to_live};
pub use update_item::handle_update_item;
pub use update_table::handle_update_table;

use std::path::PathBuf;
use std::sync::Arc;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::TableKeyInfo;

/// Check whether an operation name is recognized by the dispatch table.
///
/// Real `DynamoDB` validates the operation name before checking authentication.
/// An unknown operation with no auth headers returns `UnknownOperationException`,
/// not `MissingAuthenticationToken`. `check_operation` applies this check:
/// the server calls it before auth, and `parse_request` calls it first.
/// The PartiQL operations are known only with the `partiql` feature.
/// `CreateBackup`, `DescribeBackup`, `DeleteBackup` and
/// `RestoreTableFromBackup` are known with the `backup` feature, and on
/// wasm32 whatever the feature. On wasm32 [`dispatch`] refuses them with a
/// `ValidationException`. A native build without `backup` does not know them,
/// and [`dispatch`] answers them with an `UnknownOperationException` whose
/// message names the feature. Every other unknown operation's
/// `UnknownOperationException` has no message.
#[must_use]
pub fn is_known_operation(operation: &str) -> bool {
    matches!(
        operation,
        "CreateTable"
            | "DeleteTable"
            | "DescribeTable"
            | "ListTables"
            | "UpdateTable"
            | "DescribeEndpoints"
            | "DescribeLimits"
            | "PutItem"
            | "GetItem"
            | "DeleteItem"
            | "UpdateItem"
            | "Query"
            | "Scan"
            | "SearchVectors"
            | "BatchGetItem"
            | "BatchWriteItem"
            | "TransactGetItems"
            | "TransactWriteItems"
            | "DescribeTimeToLive"
            | "UpdateTimeToLive"
            | "TagResource"
            | "UntagResource"
            | "ListTagsOfResource"
            | "DescribeStream"
            | "ListStreams"
            | "GetShardIterator"
            | "GetRecords"
            | "ImportTable"
            | "ExportTableToPointInTime"
            | "ListBackups"
            | "DescribeContinuousBackups"
            | "UpdateContinuousBackups"
            | "RestoreTableToPointInTime"
    ) || is_known_store_backed_backup_operation(operation)
        || is_known_partiql_operation(operation)
}

/// The four store-backed backup operations, which the `backup` module serves.
fn is_store_backed_backup_operation(operation: &str) -> bool {
    matches!(
        operation,
        "CreateBackup" | "DescribeBackup" | "DeleteBackup" | "RestoreTableFromBackup"
    )
}

/// The store-backed backup operations, known with the `backup` feature, and
/// on wasm32 whatever the feature: the wasm32 build refuses them in
/// `dispatch` with a `ValidationException` that names wasm32.
#[cfg(any(feature = "backup", target_arch = "wasm32"))]
fn is_known_store_backed_backup_operation(operation: &str) -> bool {
    is_store_backed_backup_operation(operation)
}

/// A native build without the `backup` feature does not know the
/// store-backed backup operations, as a build without `partiql` does not know
/// the PartiQL operations: `check_operation` and `dispatch` answer them with
/// [`unknown_operation_error`].
#[cfg(all(not(feature = "backup"), not(target_arch = "wasm32")))]
fn is_known_store_backed_backup_operation(_operation: &str) -> bool {
    false
}

/// The `UnknownOperationException` that `check_operation` and `dispatch`
/// answer an operation with when [`is_known_operation`] does not know it.
/// A store-backed backup operation gets the message of
/// [`backup_feature_off_message`], which names the `backup` feature; every
/// other operation gets no message.
#[cfg(all(not(feature = "backup"), not(target_arch = "wasm32")))]
pub(crate) fn unknown_operation_error(operation: &str) -> DynamoDbError {
    let message = if is_store_backed_backup_operation(operation) {
        backup_feature_off_message(operation)
    } else {
        String::new()
    };
    DynamoDbError::UnknownOperationException(message)
}

/// The `UnknownOperationException` that `check_operation` and `dispatch`
/// answer an operation with when [`is_known_operation`] does not know it. It
/// has no message.
#[cfg(any(feature = "backup", target_arch = "wasm32"))]
pub(crate) fn unknown_operation_error(_operation: &str) -> DynamoDbError {
    DynamoDbError::UnknownOperationException(String::new())
}

/// PartiQL operations, known only when the `partiql` feature is on. With the
/// feature off this is always false, so the server answers them with
/// `UnknownOperationException`.
#[cfg(feature = "partiql")]
fn is_known_partiql_operation(operation: &str) -> bool {
    matches!(
        operation,
        "ExecuteStatement" | "BatchExecuteStatement" | "ExecuteTransaction"
    )
}

#[cfg(not(feature = "partiql"))]
fn is_known_partiql_operation(_operation: &str) -> bool {
    false
}
use serde::Serialize;

/// Serialize an operation output to JSON, logging and sanitizing any serialization failure.
///
/// All operation handlers should use this instead of raw `serde_json::to_value`
/// with inline `.map_err(...)`. This ensures internal error details never leak
/// to the client.
pub(crate) fn serialize_output(
    output: &impl Serialize,
) -> Result<serde_json::Value, DynamoDbError> {
    serde_json::to_value(output).map_err(|e| {
        tracing::error!(internal_error = %e, "failed to serialize operation output");
        DynamoDbError::InternalServerError("Internal server error".to_owned())
    })
}

/// Convert a `StorageError` into a sanitized `DynamoDbError`, logging internal details.
///
/// Use this for storage calls that don't go through `storage_err_to_dynamo`
/// (e.g., tagging, metadata operations that return `StorageError` directly).
/// A [`StorageError::Service`] error is the backend's own classification of
/// the failure and reaches the client through
/// [`create_table::service_err_to_dynamo`], without the fault log line.
pub(crate) fn sanitize_storage_error(e: extenddb_storage::error::StorageError) -> DynamoDbError {
    if let extenddb_storage::error::StorageError::Service(e) = e {
        return create_table::service_err_to_dynamo(e);
    }
    log_storage_fault!(e, "storage internal error");
    DynamoDbError::InternalServerError("Internal server error".to_owned())
}

/// Map a serde deserialization error to the appropriate `DynamoDB` error type.
///
/// Enum validation errors (produced by custom Deserialize impls) contain
/// "validation error detected" and should be returned as `ValidationException`.
/// All other deserialization failures are `SerializationException` (see
/// [`serialization_exception`]).
pub(crate) fn deserialize_error(e: serde_json::Error) -> DynamoDbError {
    let msg = e.to_string();
    if msg.contains("validation error detected")
        || msg.contains("may not be empty")
        || msg.contains("contains duplicates")
        || msg.contains("must not be empty")
        || msg.contains("contains invalid key")
        || msg.contains("contains invalid value")
        || msg.contains("Syntax error; key")
        || msg.contains("AttributeValue is empty")
        || msg.contains("AttributeValue has more than one datatypes set")
        || msg.contains("parameter values were invalid")
    {
        DynamoDbError::ValidationException(msg)
    } else {
        serialization_exception(msg)
    }
}

/// `serde_json::from_value` of a request body, in one
/// [`extenddb_core::types::read_request`].
pub(crate) fn read_body<T: serde::de::DeserializeOwned>(
    body: serde_json::Value,
) -> Result<T, serde_json::Error> {
    extenddb_core::types::read_request(|| serde_json::from_value(body))
}

/// Read a `PutItem`, `UpdateItem` or `DeleteItem` body into its input type.
/// In a body that holds its `TableName` and its `Item` or `Key`, the service
/// checks the number of `Expected` entries ahead of the value set of
/// `ConditionalOperator`. So when the read stops at a `ConditionalOperator`
/// string outside `[AND, OR]`, the number of entries decides the answer. An
/// `Expected` that is absent, null, or holds one entry or none gets the
/// refusal of [`extenddb_core::validation::validate_conditional_operator_usage`]
/// with the single-item write prefix (measured in us-east-1 on 2026-12-19).
/// When `TableName`, `Item` or `Key` is absent or null, the service lists that
/// member beside the value set fault in one message. This read does not give
/// that message (#2576). Any other error of the read goes to
/// [`deserialize_error`], then to [`write_read_prefix::WriteReadPrefix`].
pub(crate) fn read_single_item_write<T: serde::de::DeserializeOwned>(
    body: serde_json::Value,
    items: &[&str],
) -> Result<T, DynamoDbError> {
    use serde::Deserialize as _;
    let operator_fault = body
        .get("ConditionalOperator")
        .filter(|operator| operator.is_string())
        .and_then(|operator| extenddb_core::types::ConditionalOperator::deserialize(operator).err())
        .map(|e| e.to_string());
    let entries = match body.get("Expected") {
        None | Some(serde_json::Value::Null) => Some(0),
        Some(serde_json::Value::Object(entries)) => Some(entries.len()),
        Some(_) => None,
    };
    // Only a body whose values map holds a malformed key keeps a copy of it,
    // so the read moves the body as `read_body` does.
    let values = body
        .get("ExpressionAttributeValues")
        .and_then(serde_json::Value::as_object)
        .filter(|values| {
            values.keys().any(|key| {
                extenddb_core::serde_helpers::validate_placeholder_key(
                    key,
                    ':',
                    "ExpressionAttributeValues",
                )
                .is_err()
            })
        })
        .cloned();
    let prefix = write_read_prefix::WriteReadPrefix::of(&body, items);
    read_body(body).map_err(|e| {
        let refusal = entries
            .filter(|_| operator_fault == Some(e.to_string()))
            .and_then(|n| {
                extenddb_core::validation::validate_conditional_operator_usage(true, n).err()
            })
            .or_else(|| placeholder_key_refusal(&e, values.as_ref()));
        refusal.map_or_else(
            || prefix.apply(deserialize_error(e)),
            expression_helpers::single_item_write_prefix,
        )
    })
}

/// The refusal for an `ExpressionAttributeValues` key the read stopped on.
/// The service reads the values first: a number it cannot read, then a value
/// of 33 wrappers or more, come ahead of the key, and the key fault carries the
/// single-item write prefix (measured 2026-12-25 on `PutItem`, `DeleteItem`
/// and `UpdateItem`). A value with a missing, doubled or unknown type
/// descriptor, a JSON null, or a set with a null member is not read by the
/// service at all: it sends the key fault with no prefix and no number or
/// depth fault, as `None` here does (measured 2026-12-28 and 2026-12-31). A
/// `B` that does not decode, an empty set, a repeated set member and
/// `{"NULL": false}` are read: the key fault keeps the prefix and the numbers
/// of the other values come first (measured 2026-12-31; the service may also
/// answer the value's own fault there, #3032).
fn placeholder_key_refusal(
    fault: &serde_json::Error,
    values: Option<&serde_json::Map<String, serde_json::Value>>,
) -> Option<DynamoDbError> {
    let text = fault.to_string();
    if !text.starts_with("ExpressionAttributeValues contains invalid key") {
        return None;
    }
    let mut parsed = std::collections::HashMap::new();
    for (key, value) in values.into_iter().flatten() {
        match read_body(value.clone()) {
            Ok(value) => {
                parsed.insert(key.clone(), value);
            }
            Err(e) if is_read_value_refusal(&e.to_string()) => {}
            Err(_) => return None,
        }
    }
    let refused = extenddb_core::validation::number::operations::single_write_values(&parsed).err();
    Some(
        refused
            .unwrap_or_else(|| extenddb_core::validation::number::operations::single_write(text)),
    )
}

/// Whether the read of a value stopped after the service reads the value: a
/// `B` that does not decode, or a parameter fault other than a null set
/// member (see [`placeholder_key_refusal`]).
fn is_read_value_refusal(text: &str) -> bool {
    extenddb_core::types::is_base64_refusal(text)
        || (text.starts_with("One or more parameter values were invalid")
            && text != extenddb_core::types::NULL_SET_MEMBER)
}

/// The `SerializationException` for a deserializer's text. The text of a `B`
/// value that does not decode is the service's own and goes out as it is, an
/// empty one as no message (see `extenddb_core::types::decode_base64`). Any
/// other text follows the service's prefix.
pub(crate) fn serialization_exception(msg: String) -> DynamoDbError {
    if extenddb_core::types::is_base64_refusal(&msg) {
        DynamoDbError::SerializationException(msg)
    } else {
        DynamoDbError::SerializationException(format!(
            "Start of structure or map found where not expected: {msg}"
        ))
    }
}

/// One enum field for [`validate_enum_fields`]: where to find it in the JSON
/// body, what values are members, and how the service renders a violation.
pub(crate) struct EnumField<'a> {
    pub json_name: &'a str,
    pub valid: &'a [&'a str],
    pub clause: EnumClause<'a>,
}

/// How the service renders one enum violation inside the
/// "N validation errors detected" envelope.
pub(crate) enum EnumClause<'a> {
    /// The common form: `Value 'X' at 'field' failed to satisfy constraint:
    /// Member must satisfy enum value set: [...]`.
    Named(&'a str),
    /// A verbatim clause with no value or field prefix. `ReturnValues` is the
    /// measured case: the service reports it as a bare
    /// `Failed to satisfy constraint: Member must satisfy enum value set:
    /// [ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATE_NEW, NONE]` -- no field name,
    /// and the displayed set carries the service's own `UPDATE_NEW` typo.
    /// Measured 2026-08-24 (us-east-1) on PutItem, DeleteItem, and UpdateItem
    /// alike, so the text is reproduced verbatim rather than derived.
    Bare(&'a str),
}

/// The bare clause the service renders for a `ReturnValues` enum violation.
/// See [`EnumClause::Bare`] for why the set below does not match the accepted
/// member list.
pub(crate) const RETURN_VALUES_BARE_CLAUSE: &str = "Failed to satisfy constraint: \
     Member must satisfy enum value set: [ALL_OLD, UPDATED_OLD, ALL_NEW, UPDATE_NEW, NONE]";

/// The `ReturnValues` members the service actually accepts (the displayed set
/// in [`RETURN_VALUES_BARE_CLAUSE`] is NOT this list).
pub(crate) const RETURN_VALUES_MEMBERS: &[&str] =
    &["NONE", "ALL_OLD", "ALL_NEW", "UPDATED_OLD", "UPDATED_NEW"];

/// The full `ReturnValues` enum set, in the order the service lists it in a
/// fault that names the member.
pub(crate) const RETURN_VALUES_LISTED: &[&str] =
    &["ALL_NEW", "UPDATED_OLD", "ALL_OLD", "NONE", "UPDATED_NEW"];

/// The values of `ReturnItemCollectionMetrics`, as the service lists them.
pub(crate) const COLLECTION_METRICS_VALUES: &[&str] = &["SIZE", "NONE"];

/// Pre-validate enum fields in a JSON body and return a combined error if
/// multiple are invalid, in the order listed. Whether an operation aggregates
/// its enum violations or stops at the first is per operation on the service
/// (`PutItem` and `DeleteItem` aggregate; `UpdateItem` stops at the first, and
/// so do `Query` and `Scan` for a body whose `ExpressionAttributeValues` the
/// service can read), so callers choose by passing one list or several
/// sequential calls.
pub(crate) fn validate_enum_fields(
    body: &serde_json::Value,
    fields: &[EnumField<'_>],
) -> Result<(), DynamoDbError> {
    let errors = enum_clauses(body, fields);
    if errors.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        extenddb_core::error::validation_errors_detected(&errors),
    ))
}

/// The violation clauses of [`validate_enum_fields`], in the order of
/// `fields`, for a caller that joins them with the clauses of other members.
pub(crate) fn enum_clauses(body: &serde_json::Value, fields: &[EnumField<'_>]) -> Vec<String> {
    let Some(obj) = body.as_object() else {
        return Vec::new();
    };
    let mut errors: Vec<String> = Vec::new();
    for field in fields {
        if let Some(val) = obj.get(field.json_name)
            && let Some(s) = val.as_str()
            && !field.valid.contains(&s)
        {
            errors.push(match field.clause {
                EnumClause::Named(api_name) => format!(
                    "Value '{s}' at '{api_name}' failed to satisfy constraint: {}",
                    enum_constraint(field.valid)
                ),
                EnumClause::Bare(clause) => clause.to_owned(),
            });
        }
    }
    errors
}

/// The constraint a value outside the enum `valid` fails, as the service
/// words it.
pub(crate) fn enum_constraint(valid: &[&str]) -> String {
    format!("Member must satisfy enum value set: [{}]", valid.join(", "))
}

/// Validate the `ReturnValues` field for `PutItem` / `DeleteItem`, which accept
/// only `NONE` or `ALL_OLD`. Matches real DynamoDB's two distinct messages:
///
/// - A value that IS a valid `ReturnValues` enum member but is not allowed for
///   these operations (e.g. `UPDATED_OLD`) → `ReturnValues can only be ALL_OLD
///   or NONE`.
/// - A value that is not a `ReturnValues` enum member at all (e.g. `GARBAGE`) →
///   the generic constraint error listing the full enum set.
pub(crate) fn validate_put_delete_return_values(
    body: &serde_json::Value,
) -> Result<(), DynamoDbError> {
    if let Some(rv) = body.get("ReturnValues").and_then(serde_json::Value::as_str) {
        if rv == "NONE" || rv == "ALL_OLD" {
            return Ok(());
        }
        if RETURN_VALUES_LISTED.contains(&rv) {
            return Err(DynamoDbError::ValidationException(
                "ReturnValues can only be ALL_OLD or NONE".to_owned(),
            ));
        }
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{rv}' at 'returnValues' failed to satisfy \
             constraint: Member must satisfy enum value set: [{}]",
            RETURN_VALUES_LISTED.join(", ")
        )));
    }
    Ok(())
}
///
/// Populated by engine handlers so the server layer can record capacity,
/// returned item counts, and returned byte counts without parsing the JSON
/// response body.
#[derive(Debug, Default)]
pub struct DispatchMetrics {
    /// Consumed read capacity units (full item size, rounded up to 4 KB).
    pub read_capacity_units: f64,
    /// Consumed write capacity units (full item size, rounded up to 1 KB).
    pub write_capacity_units: f64,
    /// Number of items returned to the client.
    pub returned_item_count: u64,
    /// Total bytes of items returned to the client (pre-projection scanned size,
    /// consistent with how `DynamoDB` charges capacity on scanned data).
    pub returned_bytes: u64,
    /// GSI/LSI name when the operation targets a secondary index.
    /// Used to attribute metrics to the specific index.
    pub index_name: Option<String>,
    /// The throttle events of each table, by its catalog name, of a batch
    /// that answered 200 with entries a backend throttled: one per throttled
    /// request of a `BatchWriteItem`, and for a `BatchGetItem` one per started
    /// 16 throttled keys of the table (`batch_get_item`'s
    /// `read_throttle_events`). The server records each count as read or
    /// write throttle events: its own bucket never saw them.
    pub throttled_tables: std::collections::BTreeMap<String, u32>,
}

/// Result of an engine dispatch: the JSON response body plus sideband metrics.
#[must_use]
pub struct DispatchResult {
    /// The serialized JSON response body.
    pub body: serde_json::Value,
    /// Sideband metrics for the metrics collector.
    pub metrics: DispatchMetrics,
}

impl DispatchResult {
    /// Create a result with no sideband metrics (control-plane operations).
    pub(crate) fn body_only(body: serde_json::Value) -> Self {
        Self {
            body,
            metrics: DispatchMetrics::default(),
        }
    }
}

/// The `TableKeyInfo` the authorization layer read for a request, by table
/// name. A `None` value records a table that authorization found missing.
pub type AuthorizedKeyInfo = std::collections::HashMap<String, Option<TableKeyInfo>>;

/// Context passed to every operation handler.
/// Fix #9: region and `account_id` use Arc<str> to avoid per-request cloning.
///
/// # Catalog Query Discipline (P118)
///
/// The auth layer reads `TableKeyInfo` for every table whose partition key it
/// evaluates (`dynamodb:LeadingKeys`) and stores what it read in
/// `authorized_key_info`. Engine handlers MUST resolve those tables from this
/// snapshot instead of reading the catalog again, through
/// [`OperationContext::table_key_info`] or
/// [`OperationContext::table_key_info_uncached`]. Authorization and the engine
/// then act on the same key schema, and on the same answer to whether the
/// table exists. New per-request catalog roundtrips require justification in
/// the discussion file and principal reviewer approval.
pub struct OperationContext {
    pub storage: Arc<dyn extenddb_storage::StorageEngine>,
    /// The process's job slots and configured backup store, which the
    /// store-backed backup operations read. That subsystem is compiled only
    /// off wasm, so this field is absent in the wasm build, where
    /// [`dispatch`] refuses those operations. In a native build without the
    /// `backup` feature the field is present and holds a [`BackupRuntime`]
    /// with no store, which no operation reads: such a build does not know
    /// the store-backed backup operations and answers them with
    /// `UnknownOperationException`, and a struct literal of this type
    /// compiles with the feature on or off.
    #[cfg(not(target_arch = "wasm32"))]
    pub backup: Arc<BackupRuntime>,
    pub limits: Arc<LimitsConfig>,
    pub region: Arc<str>,
    pub account_id: Arc<str>,
    /// Allowed directories for import file operations. Empty means imports
    /// are disabled (secure default).
    pub import_paths: Arc<[Arc<PathBuf>]>,
    /// Allowed directories for export file operations. Empty means exports
    /// are disabled (secure default).
    pub export_paths: Arc<[Arc<PathBuf>]>,
    /// The `TableKeyInfo` the auth layer read for this request (P118
    /// optimization #2). Populated for single-table item operations, `Query`,
    /// `Scan`, and the batch and transaction operations; empty for table-level
    /// operations. In developer mode authorization is skipped after the
    /// single-table read, so only a single-table operation has an entry.
    pub authorized_key_info: AuthorizedKeyInfo,
    /// Auth/authz cache handles. Used by control-plane and tagging operations
    /// to issue write-through cache invalidations after the underlying state
    /// changes (e.g. `TagResource` invalidates the resource-tags cache).
    pub auth_cache: extenddb_auth::AuthCacheRegistry,
    /// Optional cached `TableKeyInfo` lookup, used by
    /// [`OperationContext::table_key_info`] for a table the auth layer did not
    /// read. When unset (e.g. unit tests), the engine falls back to direct
    /// storage lookups.
    pub table_key_info_lookup: Option<Arc<dyn extenddb_storage::TableKeyInfoLookup>>,
    /// Authorizes the item reads and writes a request names inside its body
    /// (the statements of the PartiQL operations), which the server does not
    /// authorize before dispatch. `None` refuses every such read and write.
    pub item_authorizer: Option<Arc<dyn ItemAuthorizer>>,
}

impl OperationContext {
    /// The auth layer's answer for `table_name`, if it read that table: the key
    /// info it used, or `TableNotFound` when it found the table missing. A
    /// missing table stays missing for the rest of the request even if it has
    /// since become ACTIVE, because authorization left `dynamodb:LeadingKeys`
    /// absent for it and an absent key satisfies a `ForAllValues` condition.
    /// The snapshot is authoritative for every table it names: an entry for
    /// another account is an internal error, never a reason to read the table
    /// again.
    fn authorized_table_key_info(
        &self,
        table_name: &str,
    ) -> Option<Result<TableKeyInfo, extenddb_storage::error::StorageError>> {
        use extenddb_storage::error::StorageError;
        Some(match self.authorized_key_info.get(table_name)? {
            Some(ki) if *ki.account_id == *self.account_id => Ok(ki.clone()),
            Some(_) => Err(StorageError::Internal(format!(
                "authorized key info for table {table_name} belongs to another account"
            ))),
            None => Err(StorageError::TableNotFound(table_name.to_owned())),
        })
    }

    /// `TableKeyInfo` for a single-table operation: the auth layer's snapshot
    /// when it read the table, otherwise the cached lookup, otherwise storage.
    /// This is the entry point for single-table handlers (P118 Catalog Query
    /// Discipline).
    pub(crate) async fn table_key_info(
        &self,
        table_name: &str,
    ) -> Result<TableKeyInfo, extenddb_storage::error::StorageError> {
        if let Some(result) = self.authorized_table_key_info(table_name) {
            return result;
        }
        if let Some(ref lookup) = self.table_key_info_lookup {
            return lookup.lookup(&self.account_id, table_name).await;
        }
        self.storage
            .table_key_info(&self.account_id, table_name)
            .await
    }

    /// `TableKeyInfo` for a batch or transaction handler: the auth layer's
    /// snapshot when it read the table, otherwise a direct storage read. The
    /// fallback skips the cache, as these handlers always have, so a request
    /// that authorization did not evaluate (developer mode) sees the catalog as
    /// it is now rather than a cached or negative entry.
    pub(crate) async fn table_key_info_uncached(
        &self,
        table_name: &str,
    ) -> Result<TableKeyInfo, extenddb_storage::error::StorageError> {
        if let Some(result) = self.authorized_table_key_info(table_name) {
            return result;
        }
        self.storage
            .table_key_info(&self.account_id, table_name)
            .await
    }
}

/// Dispatch an operation by name.
///
/// Returns the JSON response body and sideband metrics for the metrics collector.
pub async fn dispatch(
    operation: &str,
    body: serde_json::Value,
    ctx: &OperationContext,
    server_addr: &str,
) -> Result<DispatchResult, DynamoDbError> {
    dispatch_with_throttle_events(
        operation,
        body,
        ctx,
        server_addr,
        &mut std::collections::BTreeMap::new(),
    )
    .await
}

/// [`dispatch`], keeping the throttle events of a `BatchGetItem` or
/// `BatchWriteItem` whose every entry a backend throttled in
/// `throttled_tables`. Such a batch answers the throttle error alone; its
/// events are those `DispatchMetrics::throttled_tables` carries on a 200.
///
/// The server calls this inside the request scope
/// (`extenddb_storage::request_scope`), so everything reached from here on the
/// same task, including the storage backend and the error mappers, can read
/// the request id and operation. The trace event at entry, under the target
/// `extenddb_engine::dispatch`, is written inside that scope too. The engine
/// writes it once for each request that reaches dispatch, here or in
/// [`handle_checked_search_vectors`], and a second time for a Query or Scan
/// of an index that the server dispatches again because its key info was
/// older than the table. A request refused before dispatch writes none.
///
/// # Errors
///
/// The error of the operation's handler.
pub async fn dispatch_with_throttle_events(
    operation: &str,
    body: serde_json::Value,
    ctx: &OperationContext,
    server_addr: &str,
    throttled_tables: &mut std::collections::BTreeMap<String, u32>,
) -> Result<DispatchResult, DynamoDbError> {
    trace_dispatch_entry(operation);
    match operation {
        "CreateTable" => handle_create_table(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "DeleteTable" => handle_delete_table(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "DescribeTable" => handle_describe_table(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "ListTables" => handle_list_tables(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "UpdateTable" => handle_update_table(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "DescribeEndpoints" => {
            handle_describe_endpoints(server_addr).map(DispatchResult::body_only)
        }
        "DescribeLimits" => handle_describe_limits(&ctx.limits).map(DispatchResult::body_only),
        "PutItem" => handle_put_item(body, ctx).await,
        "GetItem" => handle_get_item(body, ctx).await,
        "DeleteItem" => handle_delete_item(body, ctx).await,
        "UpdateItem" => handle_update_item(body, ctx).await,
        "Query" => handle_query(body, ctx).await,
        "Scan" => handle_scan(body, ctx).await,
        "SearchVectors" => handle_search_vectors(body, ctx).await,
        "BatchGetItem" => batch_get_item::batch_get_item(body, ctx, throttled_tables).await,
        "BatchWriteItem" => batch_write_item::batch_write_item(body, ctx, throttled_tables).await,
        "TransactGetItems" => handle_transact_get_items(body, ctx).await,
        "TransactWriteItems" => handle_transact_write_items(body, ctx).await,
        "DescribeTimeToLive" => handle_describe_time_to_live(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "UpdateTimeToLive" => handle_update_time_to_live(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "TagResource" => handle_tag_resource(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "UntagResource" => handle_untag_resource(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "ListTagsOfResource" => handle_list_tags_of_resource(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "DescribeStream" => handle_describe_stream(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "ListStreams" => handle_list_streams(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "GetShardIterator" => handle_get_shard_iterator(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "GetRecords" => handle_get_records(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "ImportTable" => handle_import_table(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "ExportTableToPointInTime" => handle_export_table(body, ctx)
            .await
            .map(DispatchResult::body_only),
        #[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
        "CreateBackup" => backup::handle_create_backup(body, ctx)
            .await
            .map(DispatchResult::body_only),
        #[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
        "DescribeBackup" => backup::handle_describe_backup(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "ListBackups" => backup_requests::handle_list_backups(body, ctx)
            .await
            .map(DispatchResult::body_only),
        #[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
        "DeleteBackup" => backup::handle_delete_backup(body, ctx)
            .await
            .map(DispatchResult::body_only),
        #[cfg(all(feature = "backup", not(target_arch = "wasm32")))]
        "RestoreTableFromBackup" => backup::handle_restore_table_from_backup(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "DescribeContinuousBackups" => {
            backup_requests::handle_describe_continuous_backups(body, ctx)
                .await
                .map(DispatchResult::body_only)
        }
        "UpdateContinuousBackups" => backup_requests::handle_update_continuous_backups(body, ctx)
            .await
            .map(DispatchResult::body_only),
        "RestoreTableToPointInTime" => {
            backup_requests::handle_restore_table_to_point_in_time(body, ctx)
                .await
                .map(DispatchResult::body_only)
        }
        #[cfg(feature = "partiql")]
        "ExecuteStatement" => ctx.execute_statement(body).await,
        #[cfg(feature = "partiql")]
        "BatchExecuteStatement" => ctx.batch_execute_statement(body).await,
        #[cfg(feature = "partiql")]
        "ExecuteTransaction" => ctx.execute_transaction(body).await,
        // An arm above that is compiled only off wasm32 leaves its operation
        // known on wasm32 but unserved there. Today these are the four
        // store-backed backup operations, which `is_known_operation` knows on
        // wasm32 whatever the `backup` feature: the `backup` module does not
        // build for wasm32, because it uses the backup store's S3 client,
        // whose network stack needs mio, and tokio's file I/O. Such an
        // operation is refused with a ValidationException that names the
        // build, not answered as unknown, and an arm gated the same way later
        // is refused here too. This arm is compiled for wasm32 only because
        // its message names wasm32: off wasm32, a known operation without an
        // arm (an arm with a cfg of its own can leave one) answers
        // UnknownOperationException from the last arm.
        #[cfg(target_arch = "wasm32")]
        _ if is_known_operation(operation) => Err(DynamoDbError::ValidationException(
            extenddb_core::error::webassembly_unsupported_message(
                operation,
                "the code that serves it is not compiled for wasm32",
            ),
        )),
        // An operation that `is_known_operation` does not know, which
        // `check_operation` refuses with the same error, and off wasm32 a
        // known operation that no arm above serves. Off wasm32, a build
        // without the `backup` feature does not know the four store-backed
        // backup operations, and their error's message names the feature.
        _ => Err(unknown_operation_error(operation)),
    }
}

/// The trace event at dispatch entry, under the target
/// `extenddb_engine::dispatch`, with the operation. The server reaches an
/// operation's handler through [`dispatch_with_throttle_events`] or, for a
/// `SearchVectors` request it checked, [`handle_checked_search_vectors`];
/// each writes this event once.
fn trace_dispatch_entry(operation: &str) {
    tracing::trace!(target: "extenddb_engine::dispatch", operation, "dispatch");
}

/// The message of the `UnknownOperationException` that a native build
/// without the `backup` feature answers a store-backed backup operation with.
/// It names the feature, in the form of the wasm32 build's refusal
/// (`extenddb_core::error::webassembly_unsupported_message`).
#[cfg(all(not(feature = "backup"), not(target_arch = "wasm32")))]
fn backup_feature_off_message(operation: &str) -> String {
    format!(
        "{operation} is not supported by this ExtendDB build: the code that serves it is \
         compiled only with the `backup` feature of extenddb-engine."
    )
}

#[cfg(all(test, not(feature = "backup"), not(target_arch = "wasm32")))]
mod backup_feature_off_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod backup_runtime_traits_tests;

#[cfg(test)]
mod sanitize_storage_error_tests {
    use super::sanitize_storage_error;
    use extenddb_core::error::DynamoDbError;
    use extenddb_storage::error::StorageError;

    // Control: every other variant is still redacted behind the fixed string.
    #[test]
    fn other_variants_are_redacted() {
        for e in [
            StorageError::Internal("driver text".to_owned()),
            StorageError::Connection("host unreachable".to_owned()),
            StorageError::Transient("pool timeout".to_owned()),
        ] {
            match sanitize_storage_error(e) {
                DynamoDbError::InternalServerError(msg) => {
                    assert_eq!(msg, "Internal server error");
                }
                other => panic!("expected InternalServerError, got {other:?}"),
            }
        }
    }
}
