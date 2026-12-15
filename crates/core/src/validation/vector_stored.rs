// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The stored value under a vector attribute, checked on an update that
//! leaves it in place, and the value placeholders an update assigns to it.
//!
//! An item written before its table had a vector index can hold any value
//! under the attribute the index later names, and the index build leaves such
//! an item out. DynamoDB refuses an update that changes that item and leaves
//! the value in place: UpdateItem answers `ValidationException`
//! `Schema violation`, and a `TransactWriteItems` Update cancels with a
//! `ValidationError` reason. A value that stays in place through a path, as
//! in `SET emb = emb` or `SET emb = if_not_exists(emb, :v)` beside another
//! change, is refused the same way. An update that changes nothing, or that
//! removes or replaces the vector attribute, is answered as on any other
//! item. A value placeholder assigned to the vector attribute is checked as a
//! vector ahead of the condition, whatever the item holds. Measured in
//! us-east-1 on 13 Dec 2026 for stored strings, numbers, maps, booleans,
//! sets, binaries, NULL, and lists of the wrong length, of non-numbers, or
//! with a component outside the 32-bit float range, under ALL, KEYS_ONLY and
//! INCLUDE projections alike.
//!
//! Pure synchronous Rust: no async, no I/O.

use crate::error::DynamoDbError;
use crate::expression::{Expr, ExpressionMaps, UpdateAction, resolve_element_name};
use std::collections::BTreeMap;

use crate::types::{AttributeDefinition, AttributeValue, Item, VectorIndexKeyInfo};

/// [`crate::expression::apply_update_validated`] without the refusal of an update that leaves a
/// stored non-vector in place, for a caller that answers another refusal of
/// the updated item first: a PartiQL `UPDATE` that stores a value past the
/// item nesting limit is refused for that, whatever the item holds
/// (measured 2026-12-13). The update reaches [`crate::expression::apply_update_validated`]
/// when that refusal does not apply.
///
/// # Errors
///
/// As [`crate::expression::apply_update_validated`], less `Schema violation`.
pub fn apply_update_validated_changes(
    actions: &[UpdateAction],
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    vector_indexes: &[VectorIndexKeyInfo],
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let before = vector_snapshot(item, vector_indexes);
    apply_update_checking_changes(
        actions,
        item,
        &before,
        maps,
        vector_indexes,
        attribute_definitions,
    )
}

/// The stored vector values an update may leave in place, copied before it
/// applies, with the attributes it names. [`Self::validate`] refuses the
/// update that left one of them in place when it is not a vector.
#[derive(Debug)]
pub struct StoredVectors {
    before: Item,
    named: Vec<(String, Option<AttributeValue>)>,
}

impl StoredVectors {
    /// Refuse the update that turned the item into `updated` when it changed
    /// the item and left a stored non-vector in place (see
    /// [`validate_stored_vectors_kept`]).
    ///
    /// # Errors
    ///
    /// Returns `ValidationException` with [`STORED_VECTOR_SCHEMA_VIOLATION`].
    pub fn validate(
        &self,
        updated: &Item,
        vector_indexes: &[VectorIndexKeyInfo],
    ) -> Result<(), DynamoDbError> {
        validate_stored_vectors_kept(&self.before, &self.named, updated, vector_indexes)
    }
}

/// [`crate::expression::apply_update_validated`] with the refusal of an
/// update that leaves a stored non-vector in place returned for the caller
/// to run once the updated item has passed the item size limit and the
/// secondary index key checks. DynamoDB answers an updated item past the
/// size limit, and a secondary index key of the wrong type computed by the
/// update, ahead of the stored non-vector (measured 2026-12-15 in UpdateItem
/// and a TransactWriteItems Update, each request twice).
///
/// # Errors
///
/// As [`crate::expression::apply_update_validated`], less `Schema violation`.
pub fn apply_update_keeping_stored(
    actions: &[UpdateAction],
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    vector_indexes: &[VectorIndexKeyInfo],
    attribute_definitions: &[AttributeDefinition],
) -> Result<StoredVectors, DynamoDbError> {
    let before = vector_snapshot(item, vector_indexes);
    // An update can change only the attributes it names, so these are the
    // ones copied to tell whether it changed the item.
    let named = if vector_indexes.is_empty() {
        Vec::new()
    } else {
        named_snapshot(actions, item, maps)
    };
    apply_update_checking_changes(
        actions,
        item,
        &before,
        maps,
        vector_indexes,
        attribute_definitions,
    )?;
    Ok(StoredVectors { before, named })
}

pub(crate) fn apply_update_checking_changes(
    actions: &[UpdateAction],
    item: &mut BTreeMap<String, AttributeValue>,
    before: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    vector_indexes: &[VectorIndexKeyInfo],
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    crate::expression::apply_update(actions, item, maps)?;
    crate::validation::validate_vector_write_changed(
        item,
        before,
        vector_indexes,
        attribute_definitions,
    )
}

/// The message of the UpdateItem refusal.
pub const STORED_VECTOR_SCHEMA_VIOLATION: &str = "Schema violation";

/// The message of the `TransactWriteItems` cancellation reason for the same
/// fault.
pub const STORED_VECTOR_TRANSACTION_REASON: &str = "One or more parameter values were invalid";

/// The vector and search-schema attributes of `item`, copied before an
/// update changes it. Copying these alone, rather than the item, bounds the
/// copy by the index definitions instead of the item size.
#[must_use]
pub fn vector_snapshot(item: &Item, vector_indexes: &[VectorIndexKeyInfo]) -> Item {
    let mut before = Item::new();
    for index in vector_indexes {
        let names = std::iter::once(index.vector_attribute_name.as_str()).chain(
            index
                .search_schema
                .iter()
                .map(|e| e.attribute_name.as_str()),
        );
        for name in names {
            if let Some(value) = item.get(name) {
                before
                    .entry(name.to_owned())
                    .or_insert_with(|| value.clone());
            }
        }
    }
    before
}

/// The top-level attributes `actions` name, with their values in `item`
/// before the update. An update cannot change an attribute it does not name,
/// so comparing these after the update tells whether it changed the item
/// without copying the item. A name that does not resolve is left out: the
/// update then fails before the comparison.
#[must_use]
pub fn named_snapshot(
    actions: &[UpdateAction],
    item: &Item,
    maps: &ExpressionMaps,
) -> Vec<(String, Option<AttributeValue>)> {
    let mut named: Vec<(String, Option<AttributeValue>)> = Vec::new();
    for action in actions {
        let path = match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path,
        };
        let Some(Ok(name)) = path.first().map(|e| resolve_element_name(e, maps)) else {
            continue;
        };
        if !named.iter().any(|(n, _)| n.as_str() == name.as_ref()) {
            let value = item.get(name.as_ref()).cloned();
            named.push((name.into_owned(), value));
        }
    }
    named
}

/// Refuse the update that turned the item into `updated` when it changed one
/// of the `named` attributes and left in place, under the vector attribute of
/// one of `vector_indexes`, a value in `before` that the index does not
/// accept. A vector attribute the update removed or gave another value is
/// not checked here: the changed-value check covers it. The stored value is
/// parsed only when the item changed and the value was left in place.
///
/// # Errors
///
/// Returns `ValidationException` with [`STORED_VECTOR_SCHEMA_VIOLATION`].
pub fn validate_stored_vectors_kept(
    before: &Item,
    named: &[(String, Option<AttributeValue>)],
    updated: &Item,
    vector_indexes: &[VectorIndexKeyInfo],
) -> Result<(), DynamoDbError> {
    let changed = named
        .iter()
        .any(|(name, value)| updated.get(name) != value.as_ref());
    if !changed {
        return Ok(());
    }
    for index in vector_indexes {
        let name = &index.vector_attribute_name;
        if let Some(value) = before.get(name)
            && updated.get(name) == Some(value)
            && super::vector_item::validate_vector_attribute(value, index).is_err()
        {
            return Err(DynamoDbError::ValidationException(
                STORED_VECTOR_SCHEMA_VIOLATION.to_owned(),
            ));
        }
    }
    Ok(())
}

/// Check every value placeholder an UpdateItem assigns to the vector
/// attribute of one of `vector_indexes`, whatever the item holds. DynamoDB
/// answers the vector type, size or range error for such a value ahead of the
/// condition and of evaluating the other actions, also when the value equals
/// the stored one or the item does not exist (measured 2026-12-13). With
/// values refused by more than one index, the first index in the order of
/// `vector_indexes`, by index name, is reported, whatever the order of the
/// actions (measured 2026-12-14 with three indexes).
///
/// # Errors
///
/// Returns the `ValidationException` the index gives the value.
pub fn validate_vector_literal_operands(
    actions: &[UpdateAction],
    maps: &ExpressionMaps,
    vector_indexes: &[VectorIndexKeyInfo],
) -> Result<(), DynamoDbError> {
    if vector_indexes.is_empty() {
        return Ok(());
    }
    let assigned: Vec<(std::borrow::Cow<'_, str>, &AttributeValue)> = actions
        .iter()
        .filter_map(|action| {
            let UpdateAction::Set {
                path,
                value: Expr::Placeholder(placeholder),
            } = action
            else {
                return None;
            };
            let ([element], Some(value)) = (path.as_slice(), maps.values.get(placeholder)) else {
                return None;
            };
            let name = resolve_element_name(element, maps).ok()?;
            Some((name, value))
        })
        .collect();
    for index in vector_indexes {
        for (name, value) in &assigned {
            if index.vector_attribute_name == name.as_ref() {
                super::vector_item::validate_vector_attribute(value, index)?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "vector_stored_tests.rs"]
mod tests;
