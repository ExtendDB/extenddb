// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member constraint faults of a `CreateTable` or `UpdateTable` body
//! that [`crate::nested_enums`] does not record: a `BillingMode` or
//! `TableThroughputMode` outside its set, a missing member that the model
//! requires inside a structure, a key attribute name or an index name of a
//! bad length or outside the pattern, an empty `KeySchema`, a
//! `NonKeyAttributes` list of a bad size or with a name of a bad length, a
//! capacity figure that is missing or below 1, and on `UpdateTable` a
//! `MultiRegionConsistency` outside its set and a missing `RegionName`.
//!
//! The service lists these faults of the body in one
//! `N validation errors detected` message, after the wrong JSON types, the
//! table name, the tags and the `TableClass` (measured in us-east-1 on
//! 2026-11-17, 2026-12-15 and 2026-12-24, #1109). A `ReplicaUpdates` or
//! `GlobalTableWitnessUpdates` `Create` without a `RegionName` answers
//! `One or more parameter values were invalid` on the service, ahead of
//! this group and of the `TableClass`, where ExtendDB answers this group
//! (#2862). The service also lists `ReplicaUpdates: []` and a replica
//! `ProvisionedThroughputOverride` below 1, which ExtendDB leaves out
//! (#2863).
//! A missing `KeySchema` or `AttributeDefinitions` of the table itself is
//! not among them: the service names it only when no fault of this group is
//! left. [`member_order`] gives the order of the faults.

use serde_json::Value;

use extenddb_core::map_order::bucket;
use extenddb_core::validation::table_name_length::PATTERN_CLAUSE;
use extenddb_core::validation::{INDEX_NAME_BOUNDS, KEY_ATTRIBUTE_NAME_BOUNDS};

use crate::nested_enums::EnumFaults;
use crate::request_limits::MAX_PARTS;

/// The values of `BillingMode` and `TableThroughputMode`, in the service's
/// order.
const BILLING_MODES: &[&str] = &["PROVISIONED", "PAY_PER_REQUEST"];

/// The values of `KeyType`, in the service's order.
const KEY_TYPES: &[&str] = &["HASH", "RANGE"];

/// The values of `AttributeType`, in the service's order.
const ATTRIBUTE_TYPES: &[&str] = &["B", "N", "S"];

const NOT_NULL: &str = "Member must not be null";

const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";

/// The values of `MultiRegionConsistency`, in the service's order.
const MULTI_REGION_CONSISTENCIES: &[&str] = &["EVENTUAL", "STRONG"];

/// The most names a `NonKeyAttributes` list may hold.
const MAX_NON_KEY_ATTRIBUTES: usize = 20;

/// The sort key of a fault at `path`, such as
/// `globalSecondaryIndexes.1.member.projection.projectionType`. The service
/// visits the members of each structure in the order of a Java `HashMap` of
/// the member names: a table of 32 buckets for the request, whose model has
/// more than 12 members, and of 16 buckets for each structure inside it.
/// The elements of a list come in their order. This fits every order
/// measured (2026-11-17, 2026-12-15, 2026-12-24 and 2026-12-30).
///
/// shortcut: two names of one bucket sort by name, which fits the one such
/// pair measured (`create` ahead of `update` in a
/// `GlobalSecondaryIndexUpdates` element); revisit when another pair faults.
pub(crate) fn member_order(path: &str) -> Vec<(usize, &str)> {
    let mut buckets = 32;
    path.split('.')
        .filter(|segment| *segment != "member")
        .map(|segment| match segment.parse::<usize>() {
            Ok(position) => (position, ""),
            Err(_) => {
                let at = bucket(segment, buckets);
                buckets = 16;
                (at, segment)
            }
        })
        .collect()
}

impl EnumFaults {
    /// The members that a `CreateTable` body and an `UpdateTable` body both
    /// check here.
    pub(crate) fn table_members(&mut self, body: &mut Value) {
        self.one_of(
            body.get_mut("BillingMode"),
            "billingMode".into(),
            BILLING_MODES,
        );
        self.one_of(
            body.get_mut("TableThroughputMode"),
            "tableThroughputMode".into(),
            BILLING_MODES,
        );
        if let Some(spec) = body.get("StreamSpecification").filter(|v| v.is_object()) {
            self.required(spec, "StreamEnabled", "streamSpecification.streamEnabled");
        }
        self.throughput(body, "provisionedThroughput");
        self.attribute_definitions(body);
    }

    pub(crate) fn create_table_members(&mut self, body: &mut Value) {
        if let Some(keys) = body.get_mut("KeySchema") {
            self.key_schema(keys, "keySchema");
        }
        for (member, path, global) in [
            ("GlobalSecondaryIndexes", "globalSecondaryIndexes", true),
            ("LocalSecondaryIndexes", "localSecondaryIndexes", false),
        ] {
            let start = self.0.len();
            let indexes = body.get_mut(member).and_then(Value::as_array_mut);
            for (i, index) in indexes.into_iter().flatten().enumerate() {
                if self.list_full(start) {
                    break;
                }
                if index.is_object() {
                    self.index(index, &format!("{path}.{}.member", i + 1), global);
                }
            }
        }
    }

    pub(crate) fn update_table_members(&mut self, body: &mut Value) {
        self.one_of(
            body.get_mut("MultiRegionConsistency"),
            "multiRegionConsistency".into(),
            MULTI_REGION_CONSISTENCIES,
        );
        let start = self.0.len();
        let updates = body
            .get_mut("GlobalSecondaryIndexUpdates")
            .and_then(Value::as_array_mut);
        for (i, update) in updates.into_iter().flatten().enumerate() {
            if self.list_full(start) {
                break;
            }
            let at = format!("globalSecondaryIndexUpdates.{}.member", i + 1);
            if let Some(create) = update.get_mut("Create").filter(|v| v.is_object()) {
                self.index(create, &format!("{at}.create"), true);
            }
            if let Some(action) = update.get("Update").filter(|v| v.is_object()) {
                self.index_name(action, &format!("{at}.update"));
                self.throughput(action, &format!("{at}.update.provisionedThroughput"));
            }
            if let Some(action) = update.get("Delete").filter(|v| v.is_object()) {
                self.index_name(action, &format!("{at}.delete"));
            }
        }
        // The service requires a RegionName in these actions (measured
        // 2026-12-24). A ReplicaUpdates or witness Create without one gets
        // another sentence on the service, ahead of this group (#2862).
        for (member, path, actions) in [
            ("ReplicaUpdates", "replicaUpdates", ["Update", "Delete"]),
            (
                "GlobalTableWitnessUpdates",
                "globalTableWitnessUpdates",
                ["Create", "Delete"],
            ),
        ] {
            let start = self.0.len();
            let updates = body.get(member).and_then(Value::as_array);
            for (i, update) in updates.into_iter().flatten().enumerate() {
                if self.list_full(start) {
                    break;
                }
                for action in actions {
                    if let Some(action_body) = update.get(action).filter(|v| v.is_object()) {
                        let at = format!("{path}.{}.member.{}", i + 1, action.to_ascii_lowercase());
                        self.required(action_body, "RegionName", &format!("{at}.regionName"));
                    }
                }
            }
        }
    }

    /// Whether the list walk that began when the record held `start` faults
    /// has recorded [`MAX_PARTS`] of its own. The faults of later elements
    /// sort after those, so none of them would be listed, and the walk stops
    /// there to keep the record small for a long list.
    fn list_full(&self, start: usize) -> bool {
        self.0.len() - start >= MAX_PARTS
    }

    /// An element of `GlobalSecondaryIndexes` or `LocalSecondaryIndexes`, or
    /// the `Create` action of a `GlobalSecondaryIndexUpdates` element, at
    /// `at`. The `ProjectionType` is [`crate::nested_enums`]'s. Only a
    /// `global` index has a `ProvisionedThroughput` in the model, and the
    /// service skips the member on a local one (measured 2026-12-24).
    fn index(&mut self, index: &mut Value, at: &str, global: bool) {
        self.index_name(index, at);
        match index.get_mut("KeySchema") {
            None | Some(Value::Null) => self.missing(&format!("{at}.keySchema")),
            Some(keys) => self.key_schema(keys, &format!("{at}.keySchema")),
        }
        match index.get("Projection") {
            None | Some(Value::Null) => self.missing(&format!("{at}.projection")),
            Some(projection) => self.non_key_attributes(projection, at),
        }
        if global {
            self.throughput(index, &format!("{at}.provisionedThroughput"));
        }
    }

    /// The `NonKeyAttributes` of the `Projection` of the index at `at`: 1
    /// to 20 names of 1 to 255 characters. The service writes the list as
    /// Java prints it, and gives one clause for every bad name (measured
    /// 2026-12-24). A null name is skipped.
    fn non_key_attributes(&mut self, projection: &Value, at: &str) {
        let Some(names) = projection.get("NonKeyAttributes").and_then(Value::as_array) else {
            return;
        };
        let path = format!("{at}.projection.nonKeyAttributes");
        if names.is_empty() {
            self.0.push((Some("[]".into()), path, AT_LEAST_ONE.into()));
            return;
        }
        let shown = || {
            let names: Vec<&str> = names.iter().map(|n| n.as_str().unwrap_or("null")).collect();
            format!("[{}]", names.join(", "))
        };
        if names.len() > MAX_NON_KEY_ATTRIBUTES {
            let constraint =
                format!("Member must have length less than or equal to {MAX_NON_KEY_ATTRIBUTES}");
            self.0.push((Some(shown()), path.clone(), constraint));
        }
        let (min, max) = KEY_ATTRIBUTE_NAME_BOUNDS;
        if names
            .iter()
            .filter_map(Value::as_str)
            .any(|n| !(min..=max).contains(&n.chars().count()))
        {
            let constraint = format!(
                "Member must satisfy constraint: [Member must have length less than or equal \
                 to {max}, Member must have length greater than or equal to {min}]"
            );
            self.0.push((Some(shown()), path, constraint));
        }
    }

    fn index_name(&mut self, index: &Value, at: &str) {
        let path = format!("{at}.indexName");
        match index.get("IndexName") {
            None | Some(Value::Null) => self.missing(&path),
            Some(Value::String(name)) => {
                self.length(name, path.clone(), INDEX_NAME_BOUNDS);
                if name.is_empty()
                    || extenddb_core::validation::validate_table_name_chars(name).is_err()
                {
                    self.0
                        .push((Some(name.clone()), path, PATTERN_CLAUSE.into()));
                }
            }
            Some(_) => {}
        }
    }

    /// A `KeySchema` list at `at`. A `KeyType` outside its set then holds
    /// `HASH`, so that the read goes on past it. A null element is skipped
    /// and the others keep their numbers (measured 2026-12-24).
    fn key_schema(&mut self, keys: &mut Value, at: &str) {
        let Some(keys) = keys.as_array_mut() else {
            return;
        };
        if keys.is_empty() {
            self.0
                .push((Some("[]".into()), at.into(), AT_LEAST_ONE.into()));
        }
        let start = self.0.len();
        for (i, key) in keys.iter_mut().enumerate() {
            if self.list_full(start) {
                break;
            }
            if !key.is_object() {
                continue;
            }
            let at = format!("{at}.{}.member", i + 1);
            self.attribute_name(key, &at);
            self.required(key, "KeyType", &format!("{at}.keyType"));
            self.one_of(key.get_mut("KeyType"), format!("{at}.keyType"), KEY_TYPES);
        }
    }

    /// The table's `AttributeDefinitions`. An `AttributeType` outside its
    /// set then holds `B`. A null element is skipped.
    fn attribute_definitions(&mut self, body: &mut Value) {
        let start = self.0.len();
        let definitions = body
            .get_mut("AttributeDefinitions")
            .and_then(Value::as_array_mut);
        for (i, definition) in definitions.into_iter().flatten().enumerate() {
            if self.list_full(start) {
                break;
            }
            if !definition.is_object() {
                continue;
            }
            let at = format!("attributeDefinitions.{}.member", i + 1);
            self.attribute_name(definition, &at);
            let path = format!("{at}.attributeType");
            self.required(definition, "AttributeType", &path);
            self.one_of(definition.get_mut("AttributeType"), path, ATTRIBUTE_TYPES);
        }
    }

    fn attribute_name(&mut self, element: &Value, at: &str) {
        let path = format!("{at}.attributeName");
        match element.get("AttributeName") {
            None | Some(Value::Null) => self.missing(&path),
            Some(Value::String(name)) => self.length(name, path, KEY_ATTRIBUTE_NAME_BOUNDS),
            Some(_) => {}
        }
    }

    /// The capacity figures of a `ProvisionedThroughput` member of `parent`
    /// at `at`: each is required and at least 1. The service names a figure
    /// as [`whole_units`] reads it (measured 2026-12-24: 0.5, 0.9 and -0.5
    /// are written as 0).
    fn throughput(&mut self, parent: &Value, at: &str) {
        let Some(throughput) = parent
            .get("ProvisionedThroughput")
            .filter(|v| v.is_object())
        else {
            return;
        };
        for (member, path) in [
            ("ReadCapacityUnits", "readCapacityUnits"),
            ("WriteCapacityUnits", "writeCapacityUnits"),
        ] {
            let path = format!("{at}.{path}");
            match throughput.get(member) {
                None | Some(Value::Null) => self.missing(&path),
                Some(Value::Number(units)) => {
                    if let Some(whole) = whole_units(units).filter(|w| *w < 1) {
                        let constraint = "Member must have value greater than or equal to 1";
                        self.0
                            .push((Some(whole.to_string()), path, constraint.into()));
                    }
                }
                Some(_) => {}
            }
        }
    }

    fn required(&mut self, parent: &Value, member: &str, path: &str) {
        if parent.get(member).is_none_or(Value::is_null) {
            self.missing(path);
        }
    }

    fn missing(&mut self, path: &str) {
        self.0.push((None, path.into(), NOT_NULL.into()));
    }

    /// A name outside `(min, max)` characters, which is how the service
    /// counts an index name and a key attribute name.
    fn length(&mut self, name: &str, path: String, (min, max): (usize, usize)) {
        let length = name.chars().count();
        let constraint = if length < min {
            format!("Member must have length greater than or equal to {min}")
        } else if length > max {
            format!("Member must have length less than or equal to {max}")
        } else {
            return;
        };
        self.0.push((Some(name.to_owned()), path, constraint));
    }
}

/// A capacity figure as the service reads it, with its fraction dropped. A
/// whole number past the 64-bit range is held at the nearest end. A figure
/// with a fraction or an exponent keeps the low 64 bits of its whole part
/// when that part has at most 19 digits, so `-9.3e18` reads as
/// 9146744073709551616 and `9.3e18` as -9146744073709551616, and is held at
/// the nearest end when it has more (measured 2026-12-30, each figure twice).
///
/// shortcut: the body holds a figure as an `f64`, so a 19 digit whole number
/// below the range (such as `-9300000000000000000`, which the service holds
/// at the end) reads like the same figure written with a fraction, and a
/// figure that rounds to 1e19 is held at the end; revisit if the body keeps
/// the figure's text.
fn whole_units(units: &serde_json::Number) -> Option<i64> {
    if let Some(whole) = units.as_i64() {
        return Some(whole);
    }
    if units.is_u64() {
        return Some(i64::MAX);
    }
    let whole = units.as_f64()?.trunc();
    if whole.abs() < 1e19 {
        // An i128 holds the whole part exactly, and `as i64` keeps its low
        // 64 bits.
        Some(whole as i128 as i64)
    } else {
        Some(whole as i64)
    }
}

#[cfg(test)]
#[path = "table_constraints_tests.rs"]
mod tests;
