// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Size limits of secondary index key values.
//!
//! A key value of a global or local secondary index may be at most 2048 bytes
//! for a HASH attribute and 1024 bytes for a RANGE attribute. On an index whose
//! key has more than one HASH or more than one RANGE attribute, the limits
//! apply to the values of each key type added up. A value is sized as the
//! item size counts it (`types::attribute_value_size`), `S` by its UTF-8
//! bytes, `B` by its decoded bytes and a value of another type (a set, a
//! list, a map) by its whole size, except that a number takes its base-100
//! digit pair count (`value_size`), so a write
//! that checks the sizes ahead of the types refuses such a value over the
//! limit for its size.
//!
//! The service refuses a write that would put an over-limit key value into an
//! index, whether or not the item holds the index's other key attributes, and
//! leaves an item with such a value out of an index it builds over existing
//! items (an `UpdateTable` backfill, a restore). Measured in us-east-1 on
//! 2026-12-13, two runs or more of each shape:
//!
//! - `PutItem`, `BatchWriteItem`, PartiQL `INSERT` and a `TransactWriteItems`
//!   `Put` answer `Size limit exceeded for Index Key <attribute> Actual Size:
//!   <n> bytes Max Size: <max> bytes IndexName: <index>` (a transaction in
//!   the member's `ValidationError` reason). On a multi-attribute index they
//!   answer `Aggregate size for HASH key attributes [m1, m2] of index <index>
//!   has exceeded limit 2048 bytes, with actual size <n> bytes`, or the same
//!   with `RANGE` and 1024, even when one attribute alone is over.
//! - `PutItem`, `UpdateItem` and `TransactWriteItems` visit the indexes in
//!   name order, `BatchWriteItem` and the PartiQL writes in the order of a
//!   hash of the name ([`IndexKeyOrder`]), global and local indexes together;
//!   the HASH limit comes before the RANGE limit within an index.
//! - `PutItem` and a transacted `Put` check the sizes ahead of the type and
//!   empty-value checks of every index. `BatchWriteItem` and PartiQL `INSERT`
//!   check the types first, then the sizes, then the empty values.
//! - An `UpdateItem` (and a transacted or PartiQL update) checks a literal
//!   operand ahead of the condition, after the literal type check, with the
//!   wording above. A value computed from the item (an attribute copy,
//!   `if_not_exists`) and an item already holding an over-limit value are
//!   checked on the finished item after the condition, after the type and
//!   empty-value checks, with `The update expression attempted to update the
//!   secondary index key beyond allowed size limits`.
//! - The legacy `AttributeUpdates` form refuses a `PUT` value over the limit
//!   of its key type with the table key sentences of `key_size`, and an
//!   aggregate over the limit of a multi-attribute index with the aggregate
//!   sentence. A finished item over the limits is refused with `Schema
//!   violation` (the engine maps the sentence above for that form).

use crate::error::DynamoDbError;
use crate::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use crate::types::{AttributeValueUpdate, Item, KeySchemaElement, KeyType};
use value_size::key_value_size;

use super::IndexKeyRef;
use super::key_size::{hash_key_too_large, range_keys_too_large};

/// The largest HASH key value of a secondary index, in bytes.
pub const INDEX_HASH_KEY_MAX_BYTES: usize = 2048;

/// The largest RANGE key value of a secondary index, in bytes.
pub const INDEX_RANGE_KEY_MAX_BYTES: usize = 1024;

/// The refusal of an update whose finished item holds an index key value over
/// the limit, when the value was not a literal of the statement.
pub const INDEX_KEY_BEYOND_SIZE_LIMITS: &str =
    "The update expression attempted to update the secondary index key beyond allowed size limits";

fn limit(key_type: KeyType) -> usize {
    match key_type {
        KeyType::Hash => INDEX_HASH_KEY_MAX_BYTES,
        KeyType::Range => INDEX_RANGE_KEY_MAX_BYTES,
    }
}

fn key_type_word(key_type: KeyType) -> &'static str {
    match key_type {
        KeyType::Hash => "HASH",
        KeyType::Range => "RANGE",
    }
}

/// The size fault of one key type of one index, if any. `size_of` gives the
/// byte size of an attribute's value, `None` when the attribute is absent.
fn key_type_fault(
    index_name: &str,
    key_schema: &[KeySchemaElement],
    key_type: KeyType,
    multi_attribute: bool,
    size_of: &dyn Fn(&str) -> Option<usize>,
) -> Option<DynamoDbError> {
    let max = limit(key_type);
    let keys: Vec<&KeySchemaElement> = key_schema
        .iter()
        .filter(|ks| ks.key_type == key_type)
        .collect();
    if multi_attribute {
        let total = keys
            .iter()
            .filter_map(|ks| size_of(&ks.attribute_name))
            .fold(0_usize, usize::saturating_add);
        if total <= max {
            return None;
        }
        let names: Vec<&str> = keys.iter().map(|ks| ks.attribute_name.as_str()).collect();
        return Some(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Aggregate size for {} key attributes \
             [{}] of index {index_name} has exceeded limit {max} bytes, with actual size \
             {total} bytes",
            key_type_word(key_type),
            names.join(", ")
        )));
    }
    keys.iter().find_map(|ks| {
        let size = size_of(&ks.attribute_name)?;
        (size > max).then(|| {
            DynamoDbError::ValidationException(format!(
                "One or more parameter values were invalid: Size limit exceeded for Index Key {} \
                 Actual Size: {size} bytes Max Size: {max} bytes IndexName: {index_name}",
                ks.attribute_name
            ))
        })
    })
}

/// The order in which a write visits the secondary indexes of its table when
/// it checks their key sizes. Within an index the HASH limit comes before the
/// RANGE limit either way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IndexKeyOrder {
    /// Index name order, global and local indexes together: `PutItem`,
    /// `UpdateItem` and `TransactWriteItems`.
    Name,
    /// The order of a hash of the index name: `BatchWriteItem` and the
    /// PartiQL writes (`ExecuteStatement`, `BatchExecuteStatement`,
    /// `ExecuteTransaction`). The hash is the 31-multiplier polynomial of the
    /// name's characters in 32 bits with its high half folded into its low
    /// half; its low bits are a slot of a table of `3 * n` slots for `n`
    /// indexes (global and local together), rounded up to a power of two and
    /// at least 16. Indexes go in slot order, and by name within a slot.
    /// Measured in us-east-1 on 2026-12-13, two runs of each shape: on 59
    /// tables of one to 25 indexes, `BatchWriteItem` and the PartiQL writes
    /// named the index this order puts first, on 36 of them where `PutItem`
    /// named another.
    NameHash,
}

/// The slot of `name` in a table of `slots` slots (see
/// [`IndexKeyOrder::NameHash`]). Index names are ASCII.
fn name_hash_slot(name: &str, slots: usize) -> usize {
    let hash = name
        .bytes()
        .fold(0_u32, |h, b| h.wrapping_mul(31).wrapping_add(u32::from(b)));
    let folded = hash ^ (hash >> 16);
    usize::try_from(folded).unwrap_or(usize::MAX) & (slots - 1)
}

/// `indexes` in `order`.
fn ordered<'a, 'b>(
    indexes: &'a [IndexKeyRef<'b>],
    order: IndexKeyOrder,
) -> Vec<&'a IndexKeyRef<'b>> {
    let mut ordered: Vec<&IndexKeyRef<'_>> = indexes.iter().collect();
    match order {
        IndexKeyOrder::Name => ordered.sort_by(|a, b| a.index_name.cmp(b.index_name)),
        IndexKeyOrder::NameHash => {
            let slots = (indexes.len() * 3).next_power_of_two().max(16);
            ordered.sort_by(|a, b| {
                (name_hash_slot(a.index_name, slots), a.index_name)
                    .cmp(&(name_hash_slot(b.index_name, slots), b.index_name))
            });
        }
    }
    ordered
}

/// The first size fault over `indexes` in `order`, HASH before RANGE within
/// an index.
fn first_fault(
    indexes: &[IndexKeyRef<'_>],
    size_of: &dyn Fn(&str) -> Option<usize>,
    order: IndexKeyOrder,
) -> Option<DynamoDbError> {
    ordered(indexes, order).into_iter().find_map(|idx| {
        let count = |t: KeyType| idx.key_schema.iter().filter(|ks| ks.key_type == t).count();
        let multi = count(KeyType::Hash) > 1 || count(KeyType::Range) > 1;
        [KeyType::Hash, KeyType::Range]
            .into_iter()
            .find_map(|t| key_type_fault(idx.index_name, idx.key_schema, t, multi, size_of))
    })
}

fn item_sizes(item: &Item) -> impl Fn(&str) -> Option<usize> + '_ {
    |name| item.get(name).map(key_value_size)
}

/// Refuse an item that holds a secondary index key value over the size limit.
///
/// # Errors
///
/// Returns `ValidationException` with the service's sentence for the first
/// index, in name order, whose key values are over the limit.
pub fn validate_index_key_sizes(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
) -> Result<(), DynamoDbError> {
    validate_index_key_sizes_in(item, indexes, IndexKeyOrder::Name)
}

/// [`validate_index_key_sizes`] with the indexes visited in `order`.
///
/// # Errors
///
/// Returns `ValidationException` with the service's sentence for the first
/// index, in `order`, whose key values are over the limit.
pub fn validate_index_key_sizes_in(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
    order: IndexKeyOrder,
) -> Result<(), DynamoDbError> {
    first_fault(indexes, &item_sizes(item), order).map_or(Ok(()), Err)
}

/// Whether the key values `item` holds for an index with `key_schema` are
/// within the size limits. An index built over existing items leaves out an
/// item for which this is `false`.
#[must_use]
pub fn index_key_sizes_fit(item: &Item, key_schema: &[KeySchemaElement]) -> bool {
    let index = IndexKeyRef {
        index_name: "",
        key_schema,
    };
    first_fault(&[index], &item_sizes(item), IndexKeyOrder::Name).is_none()
}

/// Refuse the finished item of an update that holds a secondary index key
/// value over the size limit, with the wording the service uses for a value it
/// only knows once the statement has been applied.
///
/// # Errors
///
/// Returns `ValidationException` with [`INDEX_KEY_BEYOND_SIZE_LIMITS`].
pub fn validate_index_key_sizes_after_update(
    item: &Item,
    indexes: &[IndexKeyRef<'_>],
) -> Result<(), DynamoDbError> {
    validate_index_key_sizes(item, indexes)
        .map_err(|_| DynamoDbError::ValidationException(INDEX_KEY_BEYOND_SIZE_LIMITS.to_owned()))
}

/// Whether an update writes the item. One that writes nothing is served
/// whatever the item holds, so its finished item is not checked against the
/// size limits, and it leaves the item's index rows as they are: an item an
/// index build left out for an over-limit key stays out of the index
/// (measured 2026-12-14). That is an update with no action on an item that
/// exists (measured 2026-12-13, an item an index backfill left out), and one
/// made only of `REMOVE` and `DELETE` actions on an item that does not
/// (`expression::removes_only`; measured 2026-12-13 with a legacy `DELETE` on
/// a 1500-byte table key that a GSI keys as its RANGE key).
#[must_use]
pub fn update_writes_item(actions: &[UpdateAction], item_exists: bool) -> bool {
    if item_exists {
        !actions.is_empty()
    } else {
        !crate::expression::removes_only(actions)
    }
}

/// Refuse an update statement whose literal `SET` operands put a secondary
/// index key value over the size limit. Only a `SET` of a top-level attribute
/// to a `:value` placeholder is sized, and a multi-attribute index adds up the
/// literal operands of its key attributes.
///
/// # Errors
///
/// Returns `ValidationException` with the service's sentence for the first
/// index, in `order`, whose literal key values are over the limit, or the
/// fault of resolving a `#name`.
pub(super) fn validate_index_key_literal_sizes(
    actions: &[UpdateAction],
    indexes: &[IndexKeyRef<'_>],
    maps: &ExpressionMaps,
    order: IndexKeyOrder,
) -> Result<(), DynamoDbError> {
    let mut literals: Vec<(&str, usize)> = Vec::new();
    for action in actions {
        let UpdateAction::Set {
            path,
            value: Expr::Placeholder(placeholder),
        } = action
        else {
            continue;
        };
        let [PathElement::Attribute(raw)] = path.as_slice() else {
            continue;
        };
        let name: &str = match raw.strip_prefix('#') {
            Some(alias) => maps.resolve_name(alias)?,
            None => raw.as_str(),
        };
        if let Some(value) = maps.values.get(placeholder) {
            literals.push((name, key_value_size(value)));
        }
    }
    if literals.is_empty() {
        return Ok(());
    }
    let size_of =
        |name: &str| -> Option<usize> { literals.iter().find(|(n, _)| *n == name).map(|l| l.1) };
    first_fault(indexes, &size_of, order).map_or(Ok(()), Err)
}

/// Refuse a legacy `AttributeUpdates` request whose `PUT` values put a
/// secondary index key value over the size limit. A value over the limit of
/// its key type is refused with the table key sentence of that key type; an
/// aggregate over the limit of a multi-attribute index then gets the
/// aggregate sentence.
///
/// # Errors
///
/// Returns `ValidationException` with the sentence described above.
pub fn validate_attribute_updates_index_key_sizes<'a>(
    updates: impl IntoIterator<Item = (&'a String, &'a AttributeValueUpdate)>,
    indexes: &[IndexKeyRef<'_>],
) -> Result<(), DynamoDbError> {
    let puts: Vec<(&str, usize)> = updates
        .into_iter()
        .filter(|(_, u)| u.action.eq_ignore_ascii_case("PUT"))
        .filter_map(|(name, u)| u.value.as_ref().map(|v| (name.as_str(), key_value_size(v))))
        .collect();
    let size_of =
        |name: &str| -> Option<usize> { puts.iter().find(|(n, _)| *n == name).map(|p| p.1) };
    for idx in ordered(indexes, IndexKeyOrder::Name) {
        for ks in idx.key_schema {
            let Some(size) = size_of(&ks.attribute_name) else {
                continue;
            };
            if size > limit(ks.key_type) {
                return Err(match ks.key_type {
                    KeyType::Hash => hash_key_too_large(INDEX_HASH_KEY_MAX_BYTES),
                    KeyType::Range => range_keys_too_large(INDEX_RANGE_KEY_MAX_BYTES),
                });
            }
        }
    }
    first_fault(indexes, &size_of, IndexKeyOrder::Name).map_or(Ok(()), Err)
}

mod value_size;

#[cfg(test)]
mod tests;
