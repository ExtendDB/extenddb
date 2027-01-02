// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The nesting and empty key name refusals of `PutItem`, `UpdateItem` and
//! `DeleteItem`, with the prefix those operations use.

use super::{message, single_write, single_write_values_nesting};
use crate::error::DynamoDbError;
use crate::types::{AttributeValue, Item, UpdateItemInput};

/// The empty attribute name of a `DeleteItem` or `UpdateItem` key, then its
/// nesting, with the prefix. Measured 2026-12-18, us-east-1, each request
/// twice: a key `{"": v}` or `{"pk": S, "": v}` answers `Empty attribute
/// name` for `v` of 31 or 33 maps. A key `{"pk": <33 maps>, "": S}` answered
/// the nesting text on one send and the empty name on the other.
pub(super) fn key_names_then_nesting(key: &Item) -> Result<(), DynamoDbError> {
    if key.contains_key("") {
        return Err(single_write("Empty attribute name".to_owned()));
    }
    item_nesting(key)
}

/// The nesting refusal of an item or key, with the prefix `PutItem`,
/// `UpdateItem` and `DeleteItem` use.
pub(super) fn item_nesting(item: &Item) -> Result<(), DynamoDbError> {
    crate::validation::validate_item_nesting_depth(item).map_err(|err| single_write(message(err)))
}

/// Refuse an `UpdateItem` `AttributeUpdates` value of 33 wrappers or more,
/// with the prefix. Measured 2026-12-18, us-east-1, each request twice: an
/// `ADD` or `DELETE` of 33 maps answers the nesting text ahead of the
/// action's type check, and one of 32 maps answers the type check. Beside
/// `ExpressionAttributeValues` the usage text comes first.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn attribute_updates_wrappers(input: &UpdateItemInput) -> Result<(), DynamoDbError> {
    attribute_update_values(input)
        .try_for_each(crate::validation::validate_expression_value_nesting_depth)
        .map_err(|err| single_write(message(err)))
}

/// Refuse an `UpdateItem` `AttributeUpdates` value nested as deep as an item
/// may not be (32 maps), with the prefix, after the action's type check and
/// ahead of the table lookup (measured 2026-12-18).
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the service's text.
pub fn attribute_updates_nesting(input: &UpdateItemInput) -> Result<(), DynamoDbError> {
    single_write_values_nesting(attribute_update_values(input))
}

fn attribute_update_values(input: &UpdateItemInput) -> impl Iterator<Item = &AttributeValue> {
    input
        .attribute_updates
        .iter()
        .flat_map(|updates| updates.values().filter_map(|u| u.value.as_ref()))
}
