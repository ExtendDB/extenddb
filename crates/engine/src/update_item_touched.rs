// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `UPDATED_OLD` and `UPDATED_NEW` image of the attributes an update
//! touches.

use std::collections::BTreeMap;

use extenddb_core::expression::{ExpressionMaps, PathElement};
use extenddb_core::types::AttributeValue;

/// The part of one attribute that the update clauses touch, with the
/// elements of a list keyed by index.
pub(super) enum Touched {
    Value(AttributeValue),
    Map(BTreeMap<String, Touched>),
    List(BTreeMap<usize, Touched>),
}

impl Touched {
    pub(super) fn empty() -> Self {
        Self::Map(BTreeMap::new())
    }

    /// Place `leaf` at `path`, merging with what earlier clauses placed.
    pub(super) fn insert(
        &mut self,
        path: &[PathElement],
        leaf: AttributeValue,
        maps: &ExpressionMaps,
    ) {
        let Some((first, rest)) = path.split_first() else {
            *self = Self::Value(leaf);
            return;
        };
        match (first, &mut *self) {
            (PathElement::Attribute(name), Self::Map(map)) => {
                let resolved = name
                    .strip_prefix('#')
                    .and_then(|r| maps.names.get(r).map(String::as_str))
                    .unwrap_or(name.as_str());
                let entry = map.entry(resolved.to_owned()).or_insert_with(Self::empty);
                entry.insert(rest, leaf, maps);
            }
            (PathElement::Index(idx), Self::List(list)) => {
                list.entry(*idx)
                    .or_insert_with(Self::empty)
                    .insert(rest, leaf, maps);
            }
            (PathElement::Attribute(_), _) => {
                *self = Self::empty();
                self.insert(path, leaf, maps);
            }
            (PathElement::Index(_), _) => {
                *self = Self::List(BTreeMap::new());
                self.insert(path, leaf, maps);
            }
        }
    }

    pub(super) fn into_value(self) -> AttributeValue {
        match self {
            Self::Value(value) => value,
            Self::Map(map) => {
                AttributeValue::M(map.into_iter().map(|(k, v)| (k, v.into_value())).collect())
            }
            Self::List(list) => {
                AttributeValue::L(list.into_values().map(Self::into_value).collect())
            }
        }
    }
}

#[cfg(test)]
#[path = "update_item_touched_tests.rs"]
mod tests;
