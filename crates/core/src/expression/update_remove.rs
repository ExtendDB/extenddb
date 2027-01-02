// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Update paths resolved against the pre-update item.
//!
//! `DynamoDB` resolves every REMOVE path against the item as it was before
//! the update: `REMOVE l[0], l[1]` on a list of two empties it, and
//! `SET l[5] = :x REMOVE l[3]` on a list of three keeps the appended element.
//! It refuses a SET, REMOVE, ADD or DELETE through an element that only a
//! SET of the same update appended, at any depth below that element:
//! `SET l[3] = :m ADD l[1].n :one`, `SET l[5] = :m REMOVE l[1].n` and
//! `SET l[5] = :m REMOVE l[1].a.b` on a list of one (measured 2026-12-11 and
//! 2026-12-12), and `SET k[5] = :m, k[2].x = :v` on `k = [4, 5]` (measured
//! 2026-12-18).

use std::collections::BTreeMap;

use crate::error::DynamoDbError;
use crate::types::AttributeValue;

use super::super::ast::{PathElement, UpdateAction};
use super::super::resolver::ExpressionMaps;
use super::{remove_path, resolve_attr_name, resolve_path_to_value};

/// Refuse a SET, REMOVE, ADD or DELETE with a proper prefix that is absent
/// from `snapshot`, the pre-update item, but present in `item` because a SET
/// appended it. A prefix absent from both is left to the later steps.
pub(super) fn refuse_parent_added_by_set(
    path: &[PathElement],
    snapshot: &BTreeMap<String, AttributeValue>,
    item: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    for len in 1..path.len() {
        let prefix = &path[..len];
        if resolve_path_to_value(prefix, snapshot, maps)?.is_none()
            && resolve_path_to_value(prefix, item, maps)?.is_some()
        {
            return Err(DynamoDbError::ValidationException(
                "The document path provided in the update expression is invalid for update"
                    .to_owned(),
            ));
        }
    }
    Ok(())
}

/// One element of a REMOVE path with its name resolved, ordered so that a
/// descending sort puts a higher list index before a lower one under the
/// same parent.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    Name(String),
    Index(usize),
}

/// Apply the REMOVE actions of `actions` to `item`.
///
/// A path through an element that only a SET appended is refused. Another path
/// that does not exist in `snapshot`, the pre-update item, is a no-op.
/// The other paths are removed in descending path order, so no removal
/// shifts a list index that a later removal names. The earlier actions shift
/// no index of the pre-update item: SET replaces an element or appends one
/// past the end, and ADD and DELETE here change a value inside an element.
/// (On the service a DELETE that empties a set held directly by a list
/// element removes that element, and a REMOVE of the same update still names
/// the pre-update indexes: `REMOVE l[2] DELETE l[1] :all` on `[a, <x,y>, b, c]`
/// stores `[a, c]` (measured 2026-12-15). That DELETE is not applied here
/// (#812).)
pub(super) fn apply_removals(
    actions: &[UpdateAction],
    snapshot: &BTreeMap<String, AttributeValue>,
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let mut removals = Vec::new();
    for action in actions {
        let UpdateAction::Remove { path } = action else {
            continue;
        };
        refuse_parent_added_by_set(path, snapshot, item, maps)?;
        if resolve_path_to_value(path, snapshot, maps)?.is_some() {
            let steps = path
                .iter()
                .map(|element| match element {
                    PathElement::Attribute(_) => resolve_attr_name(element, maps).map(Step::Name),
                    PathElement::Index(idx) => Ok(Step::Index(*idx)),
                })
                .collect::<Result<Vec<_>, _>>()?;
            removals.push((steps, path));
        }
    }
    removals.sort_by(|a, b| b.0.cmp(&a.0));
    for (_, path) in removals {
        remove_path(item, path, maps)?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "update_remove_tests.rs"]
mod tests;
