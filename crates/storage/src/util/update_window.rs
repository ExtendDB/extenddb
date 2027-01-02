// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusals of a request sent while an UpdateTable change applies.
//!
//! Storage keeps an `UPDATING` table `ACTIVE` and writes the end of the
//! window to `status_transition_at`. Amazon DynamoDB refuses an UpdateTable
//! that changes the capacity, the class, the stream or the indexes, and a
//! DeleteTable, inside the window with `ResourceInUseException`. The text
//! names the change that opened the window (measured in us-east-1 on
//! 2026-11-17 and 2026-12-24, two tables per pair, #1091).

use extenddb_core::types::UpdateTableInput;
use serde::Deserialize;

use crate::error::StorageError;
use crate::util::throughput::WindowCause;
use crate::util::{StoredCapacity, changes_capacity, class_change_in_window};

const PREFIX: &str = "Attempt to change a resource which is still in use: ";

/// The change that opened a table's `UPDATING` window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowChange {
    /// A change of the units.
    Capacity,
    /// A switch of the billing mode, which also updates these GSIs.
    Switch { indexes: Vec<String> },
    /// A change of the class to `class` (`None` is `STANDARD`), which also
    /// updates these GSIs.
    Class {
        class: Option<String>,
        indexes: Vec<String>,
    },
    /// A stream enable (`true`) or disable of the stream with this label.
    Stream { label: String, enabled: bool },
}

/// The member of a stored stream specification that names its last change.
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct StreamChangeStamp {
    #[serde(rename = "StreamEnabled")]
    pub enabled: bool,
}

/// The members of a stored `provisioned_throughput` record that name the
/// window a change opened.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
pub struct CapacityStamp {
    #[serde(rename = "WindowUntil", default)]
    pub window_until: Option<f64>,
    #[serde(rename = "WindowCause", default)]
    pub window_cause: Option<WindowCause>,
}

/// What a table row stores about the change that opened a window.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowStamps<'a> {
    /// The table's class (`None` is `STANDARD`).
    pub class: Option<&'a str>,
    /// The stored stream specification's stamp.
    pub stream: Option<StreamChangeStamp>,
    /// The table's stream label.
    pub label: Option<&'a str>,
    /// The stored `provisioned_throughput` record's stamp.
    pub capacity: Option<CapacityStamp>,
    /// The names of the table's GSIs.
    pub indexes: &'a [String],
}

/// Slack for one stored instant read back (seconds): the throughput record
/// and `status_transition_at` hold the same value, to the millisecond.
const SAME_VALUE: f64 = 0.002;

/// The change that opened the window that ends at `until` (epoch seconds, the
/// stored `status_transition_at`). The request that opened it stored the same
/// end and its cause in the throughput record. A window with no such record
/// was opened by an older release, and reads as a units change.
#[must_use]
pub fn window_change(stamps: WindowStamps<'_>, until: f64) -> WindowChange {
    let cause = stamps
        .capacity
        .filter(|c| {
            c.window_until
                .is_some_and(|at| (at - until).abs() <= SAME_VALUE)
        })
        .and_then(|c| c.window_cause);
    let indexes = || stamps.indexes.to_vec();
    match (cause, stamps.stream, stamps.label) {
        (Some(WindowCause::BillingMode), _, _) => WindowChange::Switch { indexes: indexes() },
        (Some(WindowCause::TableClass), _, _) => WindowChange::Class {
            class: stamps.class.map(str::to_owned),
            indexes: indexes(),
        },
        (Some(WindowCause::Stream), Some(stream), Some(label)) => WindowChange::Stream {
            label: label.to_owned(),
            enabled: stream.enabled,
        },
        _ => WindowChange::Capacity,
    }
}

/// The refusal of an UpdateTable `input` on table `stored` inside a window
/// that `change` opened, with the service's text: a change of the capacity,
/// then a `TableClass`, then a `StreamSpecification`, then a GSI `Create` or
/// `Delete`. Inside a class change or a billing switch, which update every
/// GSI too, a GSI `Update` or `Delete` of one of them gets the index text.
/// `None` for any other request, which is served
/// (`DeletionProtectionEnabled`, measured 2026-12-24). The order between two
/// such members in one request is not measured.
#[must_use]
pub fn refuse_update_in_window(
    input: &UpdateTableInput,
    stored: &StoredCapacity<'_>,
    change: &WindowChange,
) -> Option<StorageError> {
    let table = &input.table_name;
    let updates = || input.global_secondary_index_updates.iter().flatten();
    let indexes = updates().any(|u| u.create.is_some() || u.delete.is_some());
    let updating: &[String] = match change {
        WindowChange::Switch { indexes } | WindowChange::Class { indexes, .. } => indexes,
        _ => &[],
    };
    let busy = updates()
        .filter_map(|u| {
            u.update
                .as_ref()
                .map(|a| &a.index_name)
                .or(u.delete.as_ref().map(|a| &a.index_name))
        })
        .find(|name| updating.contains(name));
    // A `ProvisionedThroughput` is refused whatever its units, the stored
    // ones and the ones before the change included (measured 2026-12-24).
    let asked = if input.provisioned_throughput.is_some() || changes_capacity(input, stored) {
        Asked::Capacity
    } else if input.table_class.is_some() {
        Asked::Class
    } else if input.stream_specification.is_some() {
        Asked::Stream
    } else if let Some(index) = busy {
        return Some(StorageError::IndexesInUse(format!(
            "{PREFIX}Index is being updated.  Table: {table} Index: {index}"
        )));
    } else if indexes {
        Asked::Index
    } else {
        return None;
    };
    let text = match change {
        WindowChange::Capacity | WindowChange::Switch { .. } => match asked {
            Asked::Capacity => format!("Table IOPS are currently being updated. Table: {table}"),
            Asked::Class => {
                format!(
                    "Can't update table class while table IOPS are being updated. Table: {table}"
                )
            }
            Asked::Stream => format!(
                "Can't enable or disable stream while table IOPS are being updated. Table: {table}"
            ),
            Asked::Index => format!(
                "Can't create or delete indexes while table IOPS are being updated. Table: {table}"
            ),
        },
        WindowChange::Class { class, .. } => {
            let class = class.as_deref().unwrap_or("STANDARD");
            let what = match asked {
                Asked::Class => return Some(class_change_in_window(table, Some(class))),
                Asked::Capacity => "Can't change table IOPS",
                Asked::Stream => "Can't change stream status",
                Asked::Index => "Can't create or delete an index",
            };
            format!(
                "{what} when a table class update is in progress. Table: {table} \
                 TableClassUpdateInProgress: {class}"
            )
        }
        WindowChange::Stream { label, enabled } => {
            let operation = if *enabled { "ENABLE" } else { "DISABLE" };
            let what = match asked {
                Asked::Capacity => "Can't change table IOPS when stream status is being updated.",
                Asked::Class => "Can't update table class when stream status is being updated.",
                Asked::Stream => "A stream status change is currently in progress.",
                Asked::Index => {
                    "Can't create or delete an index when stream status is being updated."
                }
            };
            format!("{what} Table: {table} Stream: {label} Operation: {operation}")
        }
    };
    Some(StorageError::IndexesInUse(format!("{PREFIX}{text}")))
}

/// The refusal of a DeleteTable of `table_name` inside a window that `change`
/// opened, with the service's text. A class change or a billing switch on a
/// table with a GSI updates the GSI too.
#[must_use]
pub fn refuse_delete_in_window(table_name: &str, change: &WindowChange) -> StorageError {
    StorageError::IndexesInUse(match change {
        WindowChange::Stream { .. } => {
            format!("{PREFIX}Cannot delete table while stream is being enabled/disabled.")
        }
        WindowChange::Switch { indexes } | WindowChange::Class { indexes, .. }
            if !indexes.is_empty() =>
        {
            format!(
                "{PREFIX}Cannot delete table while indexes are being created, updated, or deleted."
            )
        }
        _ => format!("{PREFIX}Table: {table_name} is in the process of being updated."),
    })
}

#[derive(Clone, Copy)]
enum Asked {
    Capacity,
    Class,
    Stream,
    Index,
}

#[cfg(test)]
#[path = "update_window_tests.rs"]
mod tests;
