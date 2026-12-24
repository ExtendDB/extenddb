// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member constraint faults of a `CreateTable` or `UpdateTable` body
//! that [`crate::nested_enums`] does not record: a `BillingMode` or
//! `TableThroughputMode` outside its set, a missing member that the model
//! requires inside a structure, a key attribute name or an index name of a
//! bad length or outside the pattern, an empty `KeySchema` or
//! `NonKeyAttributes`, and a capacity figure below 1.
//!
//! The service lists every such fault of the body in one
//! `N validation errors detected` message, after the wrong JSON types, the
//! table name, the tags and the `TableClass`, and ahead of every other check
//! (measured in us-east-1 on 2026-11-17, 2026-12-15 and 2026-12-24, #1109).
//! A missing `KeySchema` or `AttributeDefinitions` of the table itself is
//! not among them: the service names it only when no fault of this group is
//! left. [`member_order`] gives the order of the faults.

use serde_json::Value;

use extenddb_core::map_order::bucket;
use extenddb_core::validation::{INDEX_NAME_BOUNDS, KEY_ATTRIBUTE_NAME_BOUNDS};

use crate::nested_enums::EnumFaults;

/// The values of `BillingMode` and `TableThroughputMode`, in the service's
/// order.
const BILLING_MODES: &[&str] = &["PROVISIONED", "PAY_PER_REQUEST"];

/// The values of `KeyType`, in the service's order.
const KEY_TYPES: &[&str] = &["HASH", "RANGE"];

/// The values of `AttributeType`, in the service's order.
const ATTRIBUTE_TYPES: &[&str] = &["B", "N", "S"];

const NOT_NULL: &str = "Member must not be null";

const AT_LEAST_ONE: &str = "Member must have length greater than or equal to 1";

const PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

/// The sort key of a fault at `path`, such as
/// `globalSecondaryIndexes.1.member.projection.projectionType`. The service
/// visits the members of each structure in the order of a Java `HashMap` of
/// the member names: a table of 32 buckets for the request, whose model has
/// more than 12 members, and of 16 buckets for each structure inside it.
/// The elements of a list come in their order. This fits every order
/// measured (2026-11-17, 2026-12-15 and 2026-12-24).
///
/// shortcut: two names of one bucket keep the order they are recorded in,
/// which is not measured; revisit when a request faults on both.
pub(crate) fn member_order(path: &str) -> Vec<usize> {
    let mut buckets = 32;
    path.split('.')
        .filter(|segment| *segment != "member")
        .map(|segment| {
            segment.parse::<usize>().unwrap_or_else(|_| {
                let at = bucket(segment, buckets);
                buckets = 16;
                at
            })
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
        for (member, path) in [
            ("GlobalSecondaryIndexes", "globalSecondaryIndexes"),
            ("LocalSecondaryIndexes", "localSecondaryIndexes"),
        ] {
            let indexes = body.get_mut(member).and_then(Value::as_array_mut);
            for (i, index) in indexes.into_iter().flatten().enumerate() {
                self.index(index, &format!("{path}.{}.member", i + 1));
            }
        }
    }

    pub(crate) fn update_table_members(&mut self, body: &mut Value) {
        let updates = body
            .get_mut("GlobalSecondaryIndexUpdates")
            .and_then(Value::as_array_mut);
        for (i, update) in updates.into_iter().flatten().enumerate() {
            let at = format!("globalSecondaryIndexUpdates.{}.member", i + 1);
            if let Some(create) = update.get_mut("Create").filter(|v| v.is_object()) {
                self.index(create, &format!("{at}.create"));
            }
            for (action, path) in [("Update", "update"), ("Delete", "delete")] {
                if let Some(action) = update.get(action).filter(|v| v.is_object()) {
                    let at = format!("{at}.{path}");
                    self.index_name(action, &at);
                    self.throughput(action, &format!("{at}.provisionedThroughput"));
                }
            }
        }
    }

    /// An element of `GlobalSecondaryIndexes` or `LocalSecondaryIndexes`, or
    /// the `Create` action of a `GlobalSecondaryIndexUpdates` element, at
    /// `at`. The `ProjectionType` is [`crate::nested_enums`]'s.
    fn index(&mut self, index: &mut Value, at: &str) {
        self.index_name(index, at);
        match index.get_mut("KeySchema") {
            None | Some(Value::Null) => self.missing(&format!("{at}.keySchema")),
            Some(keys) => self.key_schema(keys, &format!("{at}.keySchema")),
        }
        match index.get("Projection") {
            None | Some(Value::Null) => self.missing(&format!("{at}.projection")),
            Some(projection) => {
                if projection
                    .get("NonKeyAttributes")
                    .and_then(Value::as_array)
                    .is_some_and(Vec::is_empty)
                {
                    let path = format!("{at}.projection.nonKeyAttributes");
                    self.0.push((Some("[]".into()), path, AT_LEAST_ONE.into()));
                }
            }
        }
        self.throughput(index, &format!("{at}.provisionedThroughput"));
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
                    self.0.push((Some(name.clone()), path, PATTERN.into()));
                }
            }
            Some(_) => {}
        }
    }

    /// A `KeySchema` list at `at`. A `KeyType` outside its set then holds
    /// `HASH`, so that the read goes on past it.
    fn key_schema(&mut self, keys: &mut Value, at: &str) {
        let Some(keys) = keys.as_array_mut() else {
            return;
        };
        if keys.is_empty() {
            self.0
                .push((Some("[]".into()), at.into(), AT_LEAST_ONE.into()));
        }
        for (i, key) in keys.iter_mut().enumerate() {
            let at = format!("{at}.{}.member", i + 1);
            self.attribute_name(key, &at);
            self.required(key, "KeyType", &format!("{at}.keyType"));
            self.one_of(key.get_mut("KeyType"), format!("{at}.keyType"), KEY_TYPES);
        }
    }

    /// The table's `AttributeDefinitions`. An `AttributeType` outside its
    /// set then holds `B`.
    fn attribute_definitions(&mut self, body: &mut Value) {
        let definitions = body
            .get_mut("AttributeDefinitions")
            .and_then(Value::as_array_mut);
        for (i, definition) in definitions.into_iter().flatten().enumerate() {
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
    /// at `at`. The service refuses a figure below 1 and names it as sent.
    fn throughput(&mut self, parent: &Value, at: &str) {
        let Some(throughput) = parent.get("ProvisionedThroughput") else {
            return;
        };
        for (member, path) in [
            ("ReadCapacityUnits", "readCapacityUnits"),
            ("WriteCapacityUnits", "writeCapacityUnits"),
        ] {
            if let Some(units) = throughput.get(member).and_then(Value::as_i64)
                && units < 1
            {
                let constraint = "Member must have value greater than or equal to 1";
                self.0.push((
                    Some(units.to_string()),
                    format!("{at}.{path}"),
                    constraint.into(),
                ));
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

// The row test takes its context from `partiql::test_context`, so it runs
// only with the `partiql` feature, which is on by default.
#[cfg(all(test, feature = "partiql"))]
#[path = "table_constraints_tests.rs"]
mod tests;
