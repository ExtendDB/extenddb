// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The constraint faults of several request members, answered in one
//! `N validation errors detected` message.
//!
//! DynamoDB checks the constraints of every member of a request together and
//! lists each failed one in member order (measured in us-east-1 on
//! 2026-12-17 with UpdateTable: the table's `ProvisionedThroughput`, then the
//! `GlobalSecondaryIndexUpdates` elements in order, each element's index name
//! before its throughput). [`MemberFaults`] collects them in that order.

use crate::error::DynamoDbError;

use super::{AT_LEAST_ONE, CLAUSE_LIMIT, validate_table_name_chars};

/// A `ReadCapacityUnits` or `WriteCapacityUnits` figure as the service reads
/// it: an integer as it is, a number with a fraction or an exponent truncated
/// toward zero, and a figure outside the 64-bit range saturated at its bound.
/// `crate::serde_helpers::deserialize_capacity_units` reads the table's
/// figures with this rule.
#[must_use]
pub fn capacity_figure(number: &serde_json::Number) -> i64 {
    // `as` truncates a float toward zero and saturates it at the 64-bit bounds.
    #[allow(clippy::cast_possible_truncation)]
    let float = || number.as_f64().map_or(0, |v| v as i64);
    number.as_i64().unwrap_or_else(float)
}

/// The failed constraints collected so far, each a whole clause.
#[derive(Debug, Default)]
pub struct MemberFaults {
    clauses: Vec<String>,
}

impl MemberFaults {
    /// Whether the message already lists [`CLAUSE_LIMIT`] clauses, after
    /// which the service checks no more members.
    fn full(&self) -> bool {
        self.clauses.len() >= CLAUSE_LIMIT
    }

    /// Whether no constraint has failed.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.clauses.is_empty()
    }

    /// The length clause of a name outside `bounds` (in characters), then,
    /// when `pattern` is `true`, the clause of a name outside
    /// `[a-zA-Z0-9_.-]+`. One member can bring the count past 10.
    pub fn name(&mut self, value: &str, path: &str, (min, max): (usize, usize), pattern: bool) {
        if self.full() {
            return;
        }
        let length = value.chars().count();
        if length < min {
            self.push(
                value,
                path,
                &format!("Member must have length greater than or equal to {min}"),
            );
        } else if length > max {
            self.push(
                value,
                path,
                &format!("Member must have length less than or equal to {max}"),
            );
        }
        if pattern && (value.is_empty() || validate_table_name_chars(value).is_err()) {
            self.push(
                value,
                path,
                "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
            );
        }
    }

    /// The clause of each capacity figure below 1 of the
    /// `ProvisionedThroughput` at `prefix`, `writeCapacityUnits` first.
    pub fn capacity_below_one(
        &mut self,
        read_capacity_units: i64,
        write_capacity_units: i64,
        prefix: &str,
    ) {
        self.capacity_figures(
            Some(read_capacity_units),
            Some(write_capacity_units),
            prefix,
        );
    }

    /// [`Self::capacity_below_one`] for figures that may be missing: a
    /// missing figure (`None`) gets `Value null at '<prefix>.<unit>' failed to
    /// satisfy constraint: Member must not be null` in its place,
    /// `writeCapacityUnits` first either way (measured 2026-12-17). Each figure
    /// is one member for the cut at 10.
    pub fn capacity_figures(
        &mut self,
        read_capacity_units: Option<i64>,
        write_capacity_units: Option<i64>,
        prefix: &str,
    ) {
        for (figure, unit) in [
            (write_capacity_units, "writeCapacityUnits"),
            (read_capacity_units, "readCapacityUnits"),
        ] {
            if self.full() {
                return;
            }
            let path = format!("{prefix}.{unit}");
            match figure {
                None => self.clauses.push(format!(
                    "Value null at '{path}' failed to satisfy constraint: Member must not be null"
                )),
                Some(value) if value < 1 => self.push(&value.to_string(), &path, AT_LEAST_ONE),
                Some(_) => {}
            }
        }
    }

    fn push(&mut self, value: &str, path: &str, constraint: &str) {
        self.clauses.push(format!(
            "Value '{value}' at '{path}' failed to satisfy constraint: {constraint}"
        ));
    }

    /// One `ValidationException` listing every clause, or `Ok` when there is
    /// none.
    ///
    /// # Errors
    ///
    /// `ValidationException` when a constraint failed.
    pub fn into_result(self) -> Result<(), DynamoDbError> {
        if self.clauses.is_empty() {
            return Ok(());
        }
        Err(DynamoDbError::ValidationException(
            crate::error::validation_errors_detected(&self.clauses),
        ))
    }
}
