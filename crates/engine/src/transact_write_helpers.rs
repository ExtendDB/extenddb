// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Helper types and functions for `TransactWriteItems`.
//!
//! Extracted from `transact_write_items.rs` to keep both files under the
//! 600-line limit.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    ExpressionMaps, PathElement, UpdateAction, collect_value_placeholders, expression_paths,
    refuse_operand_path_into_index_key, refuse_write_path_into_key, update_operand_paths,
    update_paths,
};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    AttributeValue, CancellationReason, ReturnConsumedCapacity, ReturnItemCollectionMetrics,
    ReturnValuesOnConditionCheckFailure, TableKeyInfo, attribute_value_size, extract_key,
    item_size_bytes,
};
use extenddb_core::validation::{
    index_key_refs, validate_attribute_values_nesting_depth,
    validate_expression_value_nesting_depth, validate_index_key_literal_operands,
    validate_index_keys, validate_key_not_empty,
};
use extenddb_storage::TransactWriteOp;
use hmac::{Hmac, Mac};
use serde_json::Value;
use sha2::Sha256;

use crate::capacity_helpers;
use crate::request_limits::{MAX_CLIENT_REQUEST_TOKEN, length_constraint};

mod canonical;

/// Pre-processed write operation with parsed expressions and resolved table info.
pub(crate) enum PreparedOp {
    Put {
        key_info: TableKeyInfo,
        item: extenddb_core::types::Item,
        condition: Option<extenddb_core::expression::Expr>,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
        stream: Option<extenddb_storage::StreamCapture>,
    },
    Delete {
        key_info: TableKeyInfo,
        key: extenddb_core::types::Item,
        condition: Option<extenddb_core::expression::Expr>,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
        stream: Option<extenddb_storage::StreamCapture>,
    },
    Update {
        key_info: TableKeyInfo,
        key: extenddb_core::types::Item,
        actions: Vec<UpdateAction>,
        condition: Option<extenddb_core::expression::Expr>,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
        stream: Option<extenddb_storage::StreamCapture>,
    },
    ConditionCheck {
        key_info: TableKeyInfo,
        key: extenddb_core::types::Item,
        condition: extenddb_core::expression::Expr,
        maps: ExpressionMaps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure,
    },
}

impl PreparedOp {
    /// The table name for this operation.
    pub(crate) fn table_name(&self) -> &str {
        &self.key_info().table_name
    }

    /// The table this operation targets.
    pub(crate) fn key_info(&self) -> &TableKeyInfo {
        match self {
            Self::Put { key_info, .. }
            | Self::Delete { key_info, .. }
            | Self::Update { key_info, .. }
            | Self::ConditionCheck { key_info, .. } => key_info,
        }
    }

    /// Approximate item size for transaction size limit enforcement.
    ///
    /// For Put operations, this returns the exact item size. For Update, Delete,
    /// and `ConditionCheck`, the full item is not yet available at validation time
    /// (it will be fetched during execution). `DynamoDB`'s 4MB limit counts the
    /// full item size as it exists or will exist post-mutation.
    ///
    /// To avoid bypassing the limit with updates that produce large items, we
    /// include the size of expression attribute values as a lower-bound estimate
    /// for the data being written by Update operations.
    pub(crate) fn item_size(&self) -> usize {
        match self {
            Self::Put { item, .. } => extenddb_core::types::item_size_bytes(item),
            Self::Delete { key, .. } | Self::ConditionCheck { key, .. } => {
                extenddb_core::types::item_size_bytes(key)
            }
            Self::Update { key, maps, .. } => {
                // Use key size + expression attribute values size as a better
                // approximation of the data involved in the update.
                let key_size = extenddb_core::types::item_size_bytes(key);
                let values_size: usize = maps.values.values().map(attribute_value_size).sum();
                key_size + values_size
            }
        }
    }

    /// Canonical `"table_name:{json_key}"` string for duplicate-target detection.
    ///
    /// Uses JSON serialization of the extracted key (`BTreeMap` guarantees sorted
    /// iteration, and `serde_json` preserves that order) so the representation is
    /// deterministic by explicit contract rather than relying on `Debug` output.
    pub(crate) fn canonical_target(&self) -> String {
        let (table, key) = match self {
            Self::Put { key_info, item, .. } => (
                &key_info.table_name,
                extract_key(item, &key_info.key_schema),
            ),
            Self::Delete { key_info, key, .. }
            | Self::Update { key_info, key, .. }
            | Self::ConditionCheck { key_info, key, .. } => (&key_info.table_name, (*key).clone()),
        };
        // Item (BTreeMap<String, AttributeValue>) is always serializable.
        format!(
            "{table}:{}",
            serde_json::to_string(&key).unwrap_or_default()
        )
    }

    /// Estimate write bytes for capacity metering.
    pub(crate) fn write_bytes(&self) -> usize {
        match self {
            Self::Put { item, .. } => item_size_bytes(item),
            // TODO(fidelity): DynamoDB charges WCU based on old item size for deletes
            // and max(old, new) for updates. The handler calls this after the write,
            // when it already holds the images the storage call returned, but this
            // method does not receive them, so the old item is not available here.
            // The handler could rate these members from the images once the numbers
            // are measured for a transaction on an item over 1 KB. Until then the key
            // size is a lower bound.
            Self::Delete { key, .. } | Self::Update { key, .. } => item_size_bytes(key),
            Self::ConditionCheck { .. } => 0,
        }
    }

    pub(crate) fn to_storage_op(&self) -> TransactWriteOp<'_> {
        match self {
            Self::Put {
                key_info,
                item,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => TransactWriteOp::Put {
                key_info,
                item,
                condition: condition.as_ref(),
                maps,
                return_values_on_ccf: *return_values_on_ccf,
                stream: stream.clone(),
            },
            Self::Delete {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => TransactWriteOp::Delete {
                key_info,
                key,
                condition: condition.as_ref(),
                maps,
                return_values_on_ccf: *return_values_on_ccf,
                stream: stream.clone(),
            },
            Self::Update {
                key_info,
                key,
                actions,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => TransactWriteOp::Update {
                key_info,
                key,
                actions,
                condition: condition.as_ref(),
                maps,
                return_values_on_ccf: *return_values_on_ccf,
                stream: stream.clone(),
            },
            Self::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
            } => TransactWriteOp::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf: *return_values_on_ccf,
            },
        }
    }

    /// Build an `ItemCollectionMetrics` stub for write operations (not `ConditionCheck`).
    pub(crate) fn item_collection_metric(
        &self,
        ricm: ReturnItemCollectionMetrics,
    ) -> Option<extenddb_core::types::ItemCollectionMetrics> {
        let (key_info, item_or_key) = match self {
            Self::Put { key_info, item, .. } => (key_info, item),
            Self::Delete { key_info, key, .. } | Self::Update { key_info, key, .. } => {
                (key_info, key)
            }
            Self::ConditionCheck { .. } => return None,
        };
        capacity_helpers::item_metrics(ricm, &key_info.key_schema, item_or_key, key_info.has_lsi)
    }

    /// The per-item cancellation reason for a key that does not fit the
    /// table's key schema, or `None` when the key is acceptable.
    ///
    /// Covers a key attribute of the wrong type, a `Put` item missing a key
    /// attribute, a `Delete`, `Update`, or `ConditionCheck` key with extra or
    /// missing attributes, and a hash or range key over its size limit. The
    /// service reports all of these as a `ValidationError` cancellation reason
    /// on the offending item. The reason text follows the service: a `Put`
    /// item keeps the single-item wording ("Type mismatch for key ..."), a
    /// `Delete`, `Update`, or `ConditionCheck` key gets "The provided key
    /// element does not match the schema". An empty key value is a top-level
    /// `ValidationException`; `key_pass_failure` checks it after this.
    pub(crate) fn key_schema_reason(
        &self,
        limits: &extenddb_core::limits::LimitsConfig,
    ) -> Option<extenddb_core::types::CancellationReason> {
        use extenddb_core::validation::{
            validate_item_keys, validate_key_shape_only, validate_key_size_limits,
        };
        let (key_info, item_or_key) = match self {
            Self::Put { key_info, item, .. } => (key_info, item),
            Self::Delete { key_info, key, .. }
            | Self::Update { key_info, key, .. }
            | Self::ConditionCheck { key_info, key, .. } => (key_info, key),
        };
        let schema_check = match self {
            Self::Put { .. } => validate_item_keys(
                item_or_key,
                &key_info.key_schema,
                &key_info.attribute_definitions,
            ),
            _ => validate_key_shape_only(
                item_or_key,
                &key_info.key_schema,
                &key_info.attribute_definitions,
            ),
        };
        let outcome = schema_check
            .and_then(|()| validate_key_size_limits(item_or_key, &key_info.key_schema, limits));
        match outcome {
            Ok(()) => None,
            Err(e) => Some(extenddb_core::types::CancellationReason::validation_error(
                e.to_string(),
            )),
        }
    }

    /// The per-item cancellation reason for an `Update` that names a key
    /// attribute in one of its actions, or `None`. The service reports it as a
    /// `ValidationError` reason, not as a top-level exception (measured).
    fn key_update_reason(&self) -> Option<CancellationReason> {
        let Self::Update {
            key_info,
            actions,
            maps,
            ..
        } = self
        else {
            return None;
        };
        validate_no_key_updates(actions, key_info, maps)
            .err()
            .map(|e| match e {
                DynamoDbError::ValidationException(message) => {
                    CancellationReason::validation_error(message)
                }
                other => CancellationReason::validation_error(other.to_string()),
            })
    }

    /// The per-item cancellation reason for a path into a key attribute in
    /// the item's expressions, or `None`. An `Update`'s update is checked
    /// before its condition (measured 2026-12-12), and the function and
    /// arithmetic operands of its update after the condition (measured
    /// 2026-12-13).
    fn key_path_reason(&self) -> Option<CancellationReason> {
        let (condition, maps, actions) = match self {
            Self::Put {
                condition, maps, ..
            }
            | Self::Delete {
                condition, maps, ..
            } => (condition.as_ref(), maps, &[][..]),
            Self::Update {
                condition,
                maps,
                actions,
                ..
            } => (condition.as_ref(), maps, actions.as_slice()),
            Self::ConditionCheck {
                condition, maps, ..
            } => (Some(condition), maps, &[][..]),
        };
        let key_info = self.key_info();
        refuse_write_path_into_key(update_paths(actions), maps, key_info)
            .and_then(|()| {
                let paths = condition.into_iter().flat_map(expression_paths);
                refuse_write_path_into_key(paths, maps, key_info)
            })
            .and_then(|()| {
                refuse_operand_path_into_index_key(update_operand_paths(actions), maps, key_info)
            })
            .err()
            .map(|e| CancellationReason::validation_error(e.to_string()))
    }

    /// Whether this item supplies a secondary index key that the storage
    /// layer refuses: a `Put` item's index key attribute of the wrong type or
    /// empty, or an `Update`'s literal operand of the wrong type for an index
    /// key.
    fn supplies_bad_index_key(&self) -> bool {
        let key_info = self.key_info();
        let indexes = index_key_refs(key_info);
        let definitions = &key_info.attribute_definitions;
        match self {
            Self::Put { item, .. } => validate_index_keys(item, &indexes, definitions).is_err(),
            Self::Update { actions, maps, .. } => {
                validate_index_key_literal_operands(actions, &indexes, definitions, maps).is_err()
            }
            Self::Delete { .. } | Self::ConditionCheck { .. } => false,
        }
    }

    /// An empty string or binary key value, as the top-level
    /// `ValidationException` the service answers.
    fn validate_key_value_not_empty(&self) -> Result<(), DynamoDbError> {
        match self {
            Self::Put { key_info, item, .. } => validate_key_not_empty(item, &key_info.key_schema),
            Self::Delete { key_info, key, .. }
            | Self::Update { key_info, key, .. }
            | Self::ConditionCheck { key_info, key, .. } => {
                validate_key_not_empty(key, &key_info.key_schema)
            }
        }
    }
}

/// The key pass of `TransactWriteItems`, run once every table is known.
///
/// One item after another, the first failing item decides. Inside an item the
/// order is the service's (measured): a key that does not fit the schema, then
/// a key attribute named in an `Update`, then a path into a key attribute,
/// each returned as the cancellation reasons of the transaction (the failing
/// item's reason, `None` for every other item), then an empty key value,
/// returned as a top-level `ValidationException`. An index key that an item
/// supplies with the wrong type, or a vector or search schema fault of the
/// item, comes before the paths of every later item, and an `Update`'s before
/// its own paths. A `Put` reports its own paths first. A later pass reports
/// these faults, so the pass checks no path of a later item (measured
/// 2026-12-12 and 2026-12-13).
pub(crate) fn key_pass_failure(
    prepared: &[PreparedOp],
    limits: &LimitsConfig,
) -> Result<Option<Vec<CancellationReason>>, DynamoDbError> {
    let mut check_paths = true;
    for (index, op) in prepared.iter().enumerate() {
        let bad_index_key = check_paths && op.supplies_bad_index_key();
        let bad_vector =
            check_paths && crate::transact_write_items::vector_write_check(op).is_err();
        let path_reason = || {
            let own_fault_first =
                (bad_index_key || bad_vector) && matches!(op, PreparedOp::Update { .. });
            (check_paths && !own_fault_first)
                .then(|| op.key_path_reason())
                .flatten()
        };
        if let Some(reason) = op
            .key_schema_reason(limits)
            .or_else(|| op.key_update_reason())
            .or_else(path_reason)
        {
            return Ok(Some(
                (0..prepared.len())
                    .map(|i| {
                        if i == index {
                            reason.clone()
                        } else {
                            CancellationReason::none()
                        }
                    })
                    .collect(),
            ));
        }
        op.validate_key_value_not_empty()?;
        check_paths &= !(bad_index_key || bad_vector);
    }
    Ok(None)
}

/// The cancellation reasons for `Update` items that store a value nested as
/// deep as an item may not hold, or `None` when no item does.
///
/// The value passes the `ExpressionAttributeValues` check
/// (`validate_value_map_nesting`) and breaks the item limit once stored. The
/// service reports `Nesting Levels have exceeded supported limits` as a
/// `ValidationError` reason on every such item, after the duplicate check and
/// alongside the other items' condition results (measured 2026-10-27).
/// ExtendDB reports the reason in the same position but gives `None` for the
/// other items, where the service gives `ConditionalCheckFailed` for an item
/// whose condition was false; the differences document carries the row.
pub(crate) fn stored_value_nesting_reasons(
    prepared: &[PreparedOp],
) -> Option<Vec<CancellationReason>> {
    let offends = |op: &PreparedOp| {
        let PreparedOp::Update { actions, maps, .. } = op else {
            return false;
        };
        let mut placeholders: Vec<String> = Vec::new();
        for action in actions {
            if let UpdateAction::Set { value, .. } = action {
                collect_value_placeholders(value, &mut placeholders);
            }
        }
        validate_attribute_values_nesting_depth(
            placeholders.iter().filter_map(|name| maps.values.get(name)),
        )
        .is_err()
    };
    let flags: Vec<bool> = prepared.iter().map(offends).collect();
    flags.iter().any(|&f| f).then(|| {
        flags
            .into_iter()
            .map(|f| {
                if f {
                    CancellationReason::validation_error(
                        "Nesting Levels have exceeded supported limits".to_owned(),
                    )
                } else {
                    CancellationReason::none()
                }
            })
            .collect()
    })
}

/// Check the nesting of every `ExpressionAttributeValues` value of one item,
/// used or not, as the service does at the start of that item's validation
/// when the item has a `ConditionExpression` or an `UpdateExpression` (see
/// `validate_expression_value_nesting_depth` for the threshold). The
/// message names the offending placeholder; keys are visited in sorted order
/// so the one reported is deterministic when several values are too deep.
pub(crate) fn validate_value_map_nesting(
    values: Option<&HashMap<String, AttributeValue>>,
) -> Result<(), DynamoDbError> {
    let Some(values) = values else {
        return Ok(());
    };
    let mut keys: Vec<&String> = values.keys().collect();
    keys.sort();
    for key in keys {
        match validate_expression_value_nesting_depth(&values[key]) {
            Ok(()) => {}
            Err(DynamoDbError::ValidationException(inner)) => {
                return Err(DynamoDbError::ValidationException(format!(
                    "ExpressionAttributeValues contains invalid value: {inner} for key {key}"
                )));
            }
            Err(other) => return Err(other),
        }
    }
    Ok(())
}

/// Check a `ClientRequestToken`: 1 to 36 characters of any kind, counted as
/// the PartiQL request checks count them. Measured on 2026-11-23: 36 `é`
/// (72 bytes) pass and 37 do not, and `_`, a space, a tab, U+0001 and
/// U+0000 pass.
pub(crate) fn validate_client_request_token(token: &str) -> Result<(), DynamoDbError> {
    match length_constraint(token, MAX_CLIENT_REQUEST_TOKEN) {
        None => Ok(()),
        Some(constraint) => Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value at 'ClientRequestToken' failed to satisfy \
             constraint: {constraint}"
        ))),
    }
}

/// The form a `ClientRequestToken` is stored in: each `\` doubled and each
/// U+0000 written `\0`, since PostgreSQL's `text` holds no U+0000. Two
/// tokens never share a stored form. A token of `[a-zA-Z0-9-]`, the only
/// kind an earlier build accepted, is stored as sent, so the tokens such a
/// build stored still match.
pub(crate) fn stored_token(token: &str) -> String {
    token.replace('\\', "\\\\").replace('\0', "\\0")
}

/// The message of the `IdempotentParameterMismatchException` that a request
/// answers when its token was used by a different request inside the
/// idempotency window. `TransactWriteItems` and `ExecuteTransaction` both
/// answer with it.
pub(crate) const IDEMPOTENT_MISMATCH_MESSAGE: &str = "Specified idempotent token was used with \
     different request parameters within the idempotency window";

/// Compute a collision-resistant fingerprint of the transaction request.
///
/// Uses HMAC-SHA256 keyed by the client request token over the JSON-serialized
/// `TransactItems` array, followed by the request's `ReturnConsumedCapacity`
/// and `ReturnItemCollectionMetrics` values. The service compares those two
/// fields on a token replay and treats an absent field as `NONE`, so each
/// field contributes to the hash only when it is not `NONE`. An
/// `ExecuteTransaction` write calls `handle_transact_write_items` with its
/// `ReturnConsumedCapacity`, so this fingerprint decides its replays too.
///
/// The hashed array holds each member in the form of its meaning (see
/// `canonical::canonical_member`), since the service replays a retry that
/// writes the same members in another form, and an `ExecuteTransaction`
/// statement sent again as the member it runs as (measured 2026-12-17). The
/// expressions are parsed with `limits`, as validation parsed them. A member
/// hashes as in the versions that hashed each member as written when it has
/// none of these: a `ConditionExpression` or an `UpdateExpression`, an
/// `ExpressionAttributeNames` or `ExpressionAttributeValues` map, a number
/// spelt other than as stored, a `B` or `BS` value without its `=` padding,
/// a set out of order and `ReturnValuesOnConditionCheckFailure` `NONE`. Any
/// other member does not: a token that such a version stored for it answers
/// `IdempotentParameterMismatchException` to an identical retry on this
/// version, and the other way round.
///
/// Versions before this change hashed the items alone. A retry replays only
/// when its fingerprint equals the stored one. A token stored before an
/// upgrade or a downgrade therefore answers as follows while the backend
/// keeps it:
/// - A token stored for a request with neither field, or with both set to
///   `NONE`, has the same fingerprint in both versions. An identical retry
///   replays in both directions.
/// - A token that an earlier version stored for a request with `TOTAL`,
///   `INDEXES` or `SIZE` answers `IdempotentParameterMismatchException` to an
///   identical retry on this version. A retry without the field replays.
/// - A token that this version stored for a request with `TOTAL`, `INDEXES`
///   or `SIZE` answers `IdempotentParameterMismatchException` to every retry
///   on an earlier version. This includes an identical retry and a retry
///   without the field.
///
/// PostgreSQL, SQLite and MongoDB keep a token for 10 minutes. Cassandra
/// keeps it with no expiry.
///
/// The keyed hash prevents an attacker from crafting a
/// different request body that produces the same fingerprint for a given token.
/// The result is truncated to 16 hex chars (64 bits) for storage efficiency
/// while remaining collision-resistant for the idempotency use case.
pub(crate) fn compute_fingerprint(
    body: &Value,
    token: &str,
    return_consumed_capacity: ReturnConsumedCapacity,
    return_item_collection_metrics: ReturnItemCollectionMetrics,
    limits: &LimitsConfig,
) -> String {
    let items = body.get("TransactItems").unwrap_or(&Value::Null);
    // The service replays a retry that writes the members of an object in
    // another order (measured 2026-11-10 for an item's attributes and
    // 2026-11-16 for a Put's members), so the hash covers a copy with the
    // members of every object sorted by name. Those are the bytes that a
    // build without serde_json's `preserve_order` feature hashed before every
    // build kept the client's order, so its stored tokens still match. A
    // build with the feature (MongoDB, or the whole workspace) hashed the
    // client's order: its token for a request whose members were not in name
    // order no longer matches.
    let mut sorted = items.clone();
    if let Value::Array(actions) = &mut sorted {
        for action in actions.iter_mut().filter_map(Value::as_object_mut) {
            action
                .values_mut()
                .filter_map(Value::as_object_mut)
                .for_each(|member| canonical::canonical_member(member, limits));
        }
    }
    sorted.sort_all_objects();
    // serde_json::to_string on a Value is infallible — all Value variants
    // are representable as JSON. Using unwrap_or_default as a defensive fallback.
    let json = serde_json::to_string(&sorted).unwrap_or_default();
    // HMAC-SHA256 accepts any key length — new_from_slice cannot fail.
    // `InvalidLength` is impossible for HMAC per RFC 2104 (oversized keys are hashed).
    #[allow(clippy::expect_used)]
    let mut mac =
        Hmac::<Sha256>::new_from_slice(token.as_bytes()).expect("HMAC accepts any key length");
    mac.update(json.as_bytes());
    // The items JSON is a complete JSON value, so a suffix that is not JSON
    // cannot coincide with the serialization of another items array.
    match return_consumed_capacity {
        ReturnConsumedCapacity::None => {}
        ReturnConsumedCapacity::Total => mac.update(b"\nReturnConsumedCapacity=TOTAL"),
        ReturnConsumedCapacity::Indexes => mac.update(b"\nReturnConsumedCapacity=INDEXES"),
    }
    match return_item_collection_metrics {
        ReturnItemCollectionMetrics::None => {}
        ReturnItemCollectionMetrics::Size => mac.update(b"\nReturnItemCollectionMetrics=SIZE"),
    }
    let result = mac.finalize().into_bytes();
    hex::encode(&result[..8])
}

/// Validate that no update action targets a key attribute.
pub(crate) fn validate_no_key_updates(
    actions: &[UpdateAction],
    key_info: &TableKeyInfo,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    for action in actions {
        let path = match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path,
        };
        if let Some(PathElement::Attribute(name)) = path.first() {
            let resolved = if let Some(ref_name) = name.strip_prefix('#') {
                maps.resolve_name(ref_name)?
            } else {
                name.as_str()
            };
            for ks in &key_info.key_schema {
                if ks.attribute_name == resolved {
                    return Err(DynamoDbError::ValidationException(format!(
                        "One or more parameter values were invalid: Cannot update attribute {}. \
                         This attribute is part of the key",
                        ks.attribute_name
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fingerprint at the default limits.
    fn compute_fingerprint(
        body: &Value,
        token: &str,
        rcc: ReturnConsumedCapacity,
        ricm: ReturnItemCollectionMetrics,
    ) -> String {
        super::compute_fingerprint(body, token, rcc, ricm, &LimitsConfig::default())
    }

    /// Each row's fingerprint under token "tok-1" is the one a build without
    /// serde_json's `preserve_order` feature stored before every build kept
    /// the client's member order: it hashed the items with the members of
    /// every object sorted by name. A retry that writes the members in another
    /// order, at either level, gets the same fingerprint.
    #[test]
    fn fingerprint_hashes_the_members_sorted_by_name() {
        for (body, stored) in [
            (
                r#"{"TransactItems":[{"Put":{"Item":{"pk":{"S":"a"}},"TableName":"t"}}]}"#,
                "ef18f4e7c37d6b12",
            ),
            (
                r#"{"TransactItems":[{"Put":{"TableName":"t","Item":{"pk":{"S":"a"}}}}]}"#,
                "ef18f4e7c37d6b12",
            ),
            (
                r#"{"TransactItems":[{"Put":{"Item":{"a":{"N":"1"},"pk":{"S":"k"}},"TableName":"t"}}]}"#,
                "89c79e090f17b7af",
            ),
            (
                r#"{"TransactItems":[{"Put":{"TableName":"t","Item":{"pk":{"S":"k"},"a":{"N":"1"}}}}]}"#,
                "89c79e090f17b7af",
            ),
        ] {
            let body: Value = serde_json::from_str(body).unwrap();
            assert_eq!(fp(&body, "tok-1"), stored, "{body}");
        }
    }

    /// A `Put` of the item `{pk: "k"}` on table `t`, with `extra` members
    /// added or replaced.
    fn put(extra: Value) -> Value {
        member(
            "Put",
            serde_json::json!({"TableName": "t", "Item": {"pk": {"S": "k"}}}),
            extra,
        )
    }

    /// An `Update` of the key `{pk: "k"}` on table `t` by `expression`.
    fn update(expression: &str, extra: Value) -> Value {
        let base = serde_json::json!({
            "TableName": "t", "Key": {"pk": {"S": "k"}}, "UpdateExpression": expression
        });
        member("Update", base, extra)
    }

    fn member(action: &str, mut base: Value, extra: Value) -> Value {
        if let (Value::Object(base), Value::Object(extra)) = (&mut base, extra) {
            base.extend(extra);
        }
        serde_json::json!({ "TransactItems": [{ action: base }] })
    }

    /// The pairs measured against the service on 2026-12-17, two sends each:
    /// `true` where the service replays the second request under the first
    /// one's token, `false` where it answers
    /// `IdempotentParameterMismatchException`. The `INSERT` and `UPDATE` rows
    /// hold the member an `ExecuteTransaction` statement is translated into.
    #[test]
    #[allow(clippy::too_many_lines)]
    fn fingerprint_hashes_the_meaning_of_each_member() {
        use serde_json::json;
        let item = |a: Value| json!({"Item": {"pk": {"S": "k"}, "a": a}});
        let x = json!({":v": {"S": "x"}});
        let xy = json!({":v": {"S": "x"}, ":w": {"S": "y"}});
        let one = json!({":v": {"N": "1"}});
        let list = json!({":v": {"L": [{"N": "1"}]}});
        let cond = |condition: &str| put(json!({ "ConditionExpression": condition }));
        let cond_v = |condition: &str, values: &Value| {
            put(json!({"ConditionExpression": condition, "ExpressionAttributeValues": values}))
        };
        let ne = |name: &str| format!("attribute_not_exists({name})");
        let (ne_a, ne_b, ne_c, ne_d) = (ne("a"), ne("b"), ne("c"), ne("d"));
        let rows = [
            (
                "number spelling",
                put(item(json!({"N": "1"}))),
                put(item(json!({"N": "1.0"}))),
                true,
            ),
            (
                "number exponent",
                put(item(json!({"N": "1"}))),
                put(item(json!({"N": "1e0"}))),
                true,
            ),
            (
                "numbers in a map and a list",
                put(item(
                    json!({"L": [{"N": "1.0"}, {"M": {"x": {"N": "1.0"}}}]}),
                )),
                put(item(json!({"L": [{"N": "1"}, {"M": {"x": {"N": "1"}}}]}))),
                true,
            ),
            (
                "string set order",
                put(item(json!({"SS": ["x", "y"]}))),
                put(item(json!({"SS": ["y", "x"]}))),
                true,
            ),
            (
                "number set order",
                put(item(json!({"NS": ["1", "2"]}))),
                put(item(json!({"NS": ["2", "1"]}))),
                true,
            ),
            (
                "binary set order",
                put(item(json!({"BS": ["YQ==", "Yg=="]}))),
                put(item(json!({"BS": ["Yg==", "YQ=="]}))),
                true,
            ),
            (
                "another set member",
                put(item(json!({"SS": ["x", "y"]}))),
                put(item(json!({"SS": ["x", "z"]}))),
                false,
            ),
            (
                "another value",
                put(item(json!({"N": "1"}))),
                put(item(json!({"N": "2"}))),
                false,
            ),
            (
                "NONE",
                put(json!({})),
                put(json!({"ReturnValuesOnConditionCheckFailure": "NONE"})),
                true,
            ),
            (
                "ALL_OLD",
                put(json!({})),
                put(json!({"ReturnValuesOnConditionCheckFailure": "ALL_OLD"})),
                false,
            ),
            (
                "a name alias",
                put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
                put(
                    json!({"ConditionExpression": "attribute_not_exists(#k)", "ExpressionAttributeNames": {"#k": "pk"}}),
                ),
                true,
            ),
            (
                "an alias of another attribute",
                put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
                put(
                    json!({"ConditionExpression": "attribute_not_exists(#k)", "ExpressionAttributeNames": {"#k": "a"}}),
                ),
                false,
            ),
            (
                "spacing and parentheses",
                put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
                put(json!({"ConditionExpression": " ( attribute_not_exists( pk ) )"})),
                true,
            ),
            (
                "an INSERT statement",
                put(
                    json!({"ConditionExpression": "attribute_not_exists(#n0)", "ExpressionAttributeNames": {"#n0": "pk"}}),
                ),
                put(json!({"ConditionExpression": "attribute_not_exists(pk)"})),
                true,
            ),
            (
                "an INSERT statement without its condition",
                put(
                    json!({"ConditionExpression": "attribute_not_exists(#n0)", "ExpressionAttributeNames": {"#n0": "pk"}}),
                ),
                put(json!({})),
                false,
            ),
            (
                "terms in another order",
                put(
                    json!({"ConditionExpression": "attribute_not_exists(pk) AND attribute_not_exists(a)"}),
                ),
                put(
                    json!({"ConditionExpression": "attribute_not_exists(a) AND attribute_not_exists(pk)"}),
                ),
                false,
            ),
            (
                "IN operands in another order",
                put(
                    json!({"ConditionExpression": "a IN (:v, :w)", "ExpressionAttributeValues": xy}),
                ),
                put(
                    json!({"ConditionExpression": "a IN (:w, :v)", "ExpressionAttributeValues": xy}),
                ),
                false,
            ),
            (
                "renamed placeholders",
                update(
                    "SET #x = :v",
                    json!({"ExpressionAttributeNames": {"#x": "a"}, "ExpressionAttributeValues": x}),
                ),
                update(
                    "SET #y = :w",
                    json!({"ExpressionAttributeNames": {"#y": "a"}, "ExpressionAttributeValues": {":w": {"S": "x"}}}),
                ),
                true,
            ),
            (
                "keyword case",
                update("SET a = :v", json!({"ExpressionAttributeValues": x})),
                update("set a=:v", json!({"ExpressionAttributeValues": x})),
                true,
            ),
            (
                "actions in another order",
                update(
                    "SET a = :v, b = :w REMOVE c",
                    json!({"ExpressionAttributeValues": xy}),
                ),
                update(
                    "REMOVE c SET b = :w, a = :v",
                    json!({"ExpressionAttributeValues": xy}),
                ),
                true,
            ),
            (
                "one value under two placeholders",
                update(
                    "SET a = :v, b = :v",
                    json!({"ExpressionAttributeValues": x}),
                ),
                update(
                    "SET a = :v, b = :w",
                    json!({"ExpressionAttributeValues": {":v": {"S": "x"}, ":w": {"S": "x"}}}),
                ),
                true,
            ),
            (
                "another value under a renamed placeholder",
                update("SET a = :v", json!({"ExpressionAttributeValues": x})),
                update(
                    "SET a = :w",
                    json!({"ExpressionAttributeValues": {":w": {"S": "y"}}}),
                ),
                false,
            ),
            (
                "an UPDATE statement",
                update(
                    "SET #n0 = #n1 + :v0",
                    json!({
                        "ConditionExpression": "attribute_exists(#n2)",
                        "ExpressionAttributeNames": {"#n0": "n", "#n1": "n", "#n2": "pk"},
                        "ExpressionAttributeValues": {":v0": {"N": "1.0"}}
                    }),
                ),
                update(
                    "SET n = n + :v",
                    json!({
                        "ConditionExpression": "attribute_exists(pk)",
                        "ExpressionAttributeValues": {":v": {"N": "1"}}
                    }),
                ),
                true,
            ),
            (
                "operands of + in another order",
                update("SET n = n + :v", json!({"ExpressionAttributeValues": one})),
                update("SET n = :v + n", json!({"ExpressionAttributeValues": one})),
                false,
            ),
            (
                "- in place of +",
                update("SET n = n - :v", json!({"ExpressionAttributeValues": one})),
                update("SET n = n + :v", json!({"ExpressionAttributeValues": one})),
                false,
            ),
            (
                "function arguments in another order",
                update(
                    "SET l = list_append(l, :v)",
                    json!({"ExpressionAttributeValues": list}),
                ),
                update(
                    "SET l = list_append(:v, l)",
                    json!({"ExpressionAttributeValues": list}),
                ),
                false,
            ),
            (
                "a list index and a map key 0",
                cond("attribute_not_exists(a[0])"),
                put(
                    json!({"ConditionExpression": "attribute_not_exists(a.#z)", "ExpressionAttributeNames": {"#z": "0"}}),
                ),
                false,
            ),
            (
                "NOT left out",
                cond("NOT attribute_exists(a)"),
                cond("attribute_exists(a)"),
                false,
            ),
            (
                "< in place of <=",
                cond_v("attribute_not_exists(n) OR n <= :v", &one),
                cond_v("attribute_not_exists(n) OR n < :v", &one),
                false,
            ),
            (
                "BETWEEN bounds in another order",
                cond("attribute_not_exists(n) OR n BETWEEN lo AND hi"),
                cond("attribute_not_exists(n) OR n BETWEEN hi AND lo"),
                false,
            ),
            (
                "an AND chain, the last terms in parentheses",
                cond(&format!("{ne_a} AND {ne_b} AND {ne_c}")),
                cond(&format!("{ne_a} AND ({ne_b} AND {ne_c})")),
                true,
            ),
            (
                "an AND chain of four, nested from the right in parentheses",
                cond(&format!("{ne_a} AND {ne_b} AND {ne_c} AND {ne_d}")),
                cond(&format!("{ne_a} AND ({ne_b} AND ({ne_c} AND {ne_d}))")),
                true,
            ),
            (
                "an AND chain, the first terms in parentheses",
                cond(&format!("{ne_a} AND {ne_b} AND {ne_c}")),
                cond(&format!("({ne_a} AND {ne_b}) AND {ne_c}")),
                false,
            ),
            (
                "an AND chain of four in two groups",
                cond(&format!("{ne_a} AND {ne_b} AND {ne_c} AND {ne_d}")),
                cond(&format!("({ne_a} AND {ne_b}) AND ({ne_c} AND {ne_d})")),
                false,
            ),
            (
                "an OR chain, the last terms in parentheses",
                cond(&format!("{ne_a} OR {ne_b} OR {ne_c}")),
                cond(&format!("{ne_a} OR ({ne_b} OR {ne_c})")),
                true,
            ),
            (
                "an OR chain of four in two groups",
                cond(&format!("{ne_a} OR {ne_b} OR {ne_c} OR {ne_d}")),
                cond(&format!("({ne_a} OR {ne_b}) OR ({ne_c} OR {ne_d})")),
                false,
            ),
            (
                "AND ahead of OR, in parentheses",
                cond(&format!("{ne_a} OR {ne_b} AND {ne_c}")),
                cond(&format!("{ne_a} OR ({ne_b} AND {ne_c})")),
                true,
            ),
            (
                "one term in parentheses",
                cond(&format!("{ne_a} AND {ne_b}")),
                cond(&format!("({ne_a}) AND {ne_b}")),
                true,
            ),
        ];
        for (id, first, second, same) in rows {
            assert_eq!(fp(&first, "tok-1") == fp(&second, "tok-1"), same, "{id}");
        }
    }

    /// A member whose expression does not parse keeps its maps, so two such
    /// members with other values do not share a fingerprint. Validation
    /// refuses the member before its token is looked up.
    #[test]
    fn a_member_whose_expression_does_not_parse_keeps_its_maps() {
        let member = |value: &str| {
            put(serde_json::json!({
                "ConditionExpression": "attribute_not_exists(",
                "ExpressionAttributeValues": {":v": {"S": value}}
            }))
        };
        assert_ne!(fp(&member("x"), "tok-1"), fp(&member("y"), "tok-1"));
    }

    /// An AND chain of 100,000 terms, which a `max_expression_tokens` above
    /// the default lets through, nests 100,000 levels from the right. It is
    /// written and taken apart in a loop, so it fits a test thread's stack.
    #[test]
    fn a_long_chain_is_written_in_a_loop() {
        let limits = LimitsConfig {
            max_expression_tokens: 1_000_000,
            ..LimitsConfig::default()
        };
        let condition = vec!["a = b"; 100_000].join(" AND ");
        let body = put(serde_json::json!({ "ConditionExpression": condition }));
        let long = super::compute_fingerprint(&body, "tok-1", NO_RCC, NO_RICM, &limits);
        assert_ne!(long, fp(&put(serde_json::json!({})), "tok-1"));
    }

    #[test]
    fn validate_token_valid() {
        assert!(validate_client_request_token("abc-123").is_ok());
        assert!(validate_client_request_token("a").is_ok());
        assert!(validate_client_request_token(&"a".repeat(36)).is_ok());
    }

    /// The rows measured on DynamoDB on 2026-11-23 (T0 to T12, a `\` and a
    /// `\` before `0`): each token, the constraint its refusal names (`None`
    /// when it passes) and its stored form when that differs.
    #[test]
    fn client_request_tokens() {
        let short = Some("Member must have length greater than or equal to 1");
        let long = Some("Member must have length less than or equal to 36");
        let rows = [
            ("T0", "a".repeat(36), None, None),
            ("T1", "a".repeat(37), long, None),
            ("T2", "abc_def".to_owned(), None, None),
            ("T3", "abc def".to_owned(), None, None),
            ("T4", String::new(), short, None),
            ("T5", "_".repeat(37), long, None),
            ("T6", "a".repeat(36) + "_", long, None),
            ("T7", "\u{e9}".repeat(36), None, None),
            ("T8", "\u{e9}".repeat(37), long, None),
            ("T9", "abc\u{1}def".to_owned(), None, None),
            ("T10", "abc\tdef".to_owned(), None, None),
            ("T11", "abc\0def".to_owned(), None, Some("abc\\0def")),
            ("T12", "\0".to_owned(), None, Some("\\0")),
            ("backslash", "\\".to_owned(), None, Some("\\\\")),
            ("backslash 0", "\\0".to_owned(), None, Some("\\\\0")),
        ];
        for (id, token, constraint, stored) in rows {
            let answer = match validate_client_request_token(&token) {
                Ok(()) => None,
                Err(DynamoDbError::ValidationException(m)) => Some(m),
                Err(e) => panic!("{id}: {e:?}"),
            };
            let want = constraint.map(|c| {
                format!(
                    "1 validation error detected: Value at 'ClientRequestToken' failed to \
                     satisfy constraint: {c}"
                )
            });
            assert_eq!(answer, want, "{id}");
            assert_eq!(stored_token(&token), stored.unwrap_or(&token), "{id}");
        }
    }

    const NO_RCC: ReturnConsumedCapacity = ReturnConsumedCapacity::None;
    const NO_RICM: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics::None;

    fn fp(body: &Value, token: &str) -> String {
        compute_fingerprint(body, token, NO_RCC, NO_RICM)
    }

    #[test]
    fn fingerprint_deterministic() {
        let body: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t"}}]});
        let a = fp(&body, "tok-1");
        let b = fp(&body, "tok-1");
        assert_eq!(a, b);
    }

    #[test]
    fn fingerprint_differs_for_different_ops() {
        let a: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t1"}}]});
        let b: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t2"}}]});
        assert_ne!(fp(&a, "tok-1"), fp(&b, "tok-1"));
    }

    /// A Return field is added to the hashed items, so a retry that sets the
    /// field and changes the items is a mismatch, not a replay.
    #[test]
    fn fingerprint_differs_for_different_ops_with_total() {
        let a: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t1"}}]});
        let b: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t2"}}]});
        let total =
            |body| compute_fingerprint(body, "tok-1", ReturnConsumedCapacity::Total, NO_RICM);
        assert_ne!(total(&a), total(&b));
    }

    #[test]
    fn fingerprint_differs_for_different_ops_with_size() {
        let a: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t1"}}]});
        let b: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t2"}}]});
        let size =
            |body| compute_fingerprint(body, "tok-1", NO_RCC, ReturnItemCollectionMetrics::Size);
        assert_ne!(size(&a), size(&b));
    }

    #[test]
    fn fingerprint_differs_for_different_tokens() {
        let body: Value = serde_json::json!({"TransactItems": [{"Put": {"TableName": "t"}}]});
        assert_ne!(fp(&body, "tok-1"), fp(&body, "tok-2"));
    }

    /// The value stored for this body and token by 744ea291, whose fingerprint
    /// hashed `TransactItems` alone. A request with neither Return field, or
    /// with both set to NONE, must keep producing it so tokens stored before
    /// the upgrade still replay.
    const PINNED_ITEMS_ONLY: &str = "ef18f4e7c37d6b12";

    /// The values this version stores for this body and token when a Return
    /// field is set. A later version must keep producing them so these tokens
    /// replay after an upgrade, which fixes the suffix bytes and their order.
    const PINNED_TOTAL: &str = "8fa51ffc1314a046";
    const PINNED_INDEXES: &str = "ee2c3412f0fdbdf1";
    const PINNED_SIZE: &str = "70eb830c93e9079f";
    const PINNED_TOTAL_SIZE: &str = "e9957d3c7431e1d4";

    /// Keys are written in sorted order at every level so the serialized
    /// JSON is the same whether serde_json sorts map keys or preserves
    /// insertion order (the MongoDB build enables `preserve_order` through
    /// bson).
    fn pinned_body() -> Value {
        serde_json::json!({"TransactItems": [{"Put": {"Item": {"pk": {"S": "a"}}, "TableName": "t"}}]})
    }

    #[test]
    fn fingerprint_items_only_keeps_stored_value() {
        assert_eq!(fp(&pinned_body(), "tok-1"), PINNED_ITEMS_ONLY);
    }

    #[test]
    fn fingerprint_with_return_fields_keeps_stored_values() {
        let body = pinned_body();
        let f = |rcc, ricm| compute_fingerprint(&body, "tok-1", rcc, ricm);
        let total = ReturnConsumedCapacity::Total;
        let indexes = ReturnConsumedCapacity::Indexes;
        let size = ReturnItemCollectionMetrics::Size;
        assert_eq!(f(total, NO_RICM), PINNED_TOTAL, "TOTAL");
        assert_eq!(f(indexes, NO_RICM), PINNED_INDEXES, "INDEXES");
        assert_eq!(f(NO_RCC, size), PINNED_SIZE, "SIZE");
        assert_eq!(f(total, size), PINNED_TOTAL_SIZE, "TOTAL with SIZE");
    }

    #[test]
    fn fingerprint_none_equals_absent() {
        let mut body = pinned_body();
        body["ReturnConsumedCapacity"] = Value::String("NONE".to_owned());
        body["ReturnItemCollectionMetrics"] = Value::String("NONE".to_owned());
        assert_eq!(
            compute_fingerprint(
                &body,
                "tok-1",
                ReturnConsumedCapacity::None,
                ReturnItemCollectionMetrics::None
            ),
            PINNED_ITEMS_ONLY
        );
    }

    #[test]
    fn fingerprint_differs_for_return_consumed_capacity() {
        let body = pinned_body();
        let total = compute_fingerprint(&body, "tok-1", ReturnConsumedCapacity::Total, NO_RICM);
        let indexes = compute_fingerprint(&body, "tok-1", ReturnConsumedCapacity::Indexes, NO_RICM);
        assert_ne!(total, PINNED_ITEMS_ONLY);
        assert_ne!(indexes, PINNED_ITEMS_ONLY);
        assert_ne!(total, indexes);
        assert_eq!(
            total,
            compute_fingerprint(&body, "tok-1", ReturnConsumedCapacity::Total, NO_RICM)
        );
    }

    #[test]
    fn fingerprint_differs_for_return_item_collection_metrics() {
        let body = pinned_body();
        let size = compute_fingerprint(&body, "tok-1", NO_RCC, ReturnItemCollectionMetrics::Size);
        let both = compute_fingerprint(
            &body,
            "tok-1",
            ReturnConsumedCapacity::Total,
            ReturnItemCollectionMetrics::Size,
        );
        let total = compute_fingerprint(&body, "tok-1", ReturnConsumedCapacity::Total, NO_RICM);
        assert_ne!(size, PINNED_ITEMS_ONLY);
        assert_ne!(size, total);
        assert_ne!(both, total);
        assert_ne!(both, size);
    }
}
