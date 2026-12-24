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
use serde::{Deserialize, Serialize};

use crate::error::StorageError;
use crate::util::{StoredCapacity, changes_capacity, class_change_in_window};

const PREFIX: &str = "Attempt to change a resource which is still in use: ";

/// The change that opened a table's `UPDATING` window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WindowChange {
    /// A change of the billing mode or the units.
    Capacity,
    /// A change of the class to this class (`None` is `STANDARD`).
    Class(Option<String>),
    /// A stream enable (`true`) or disable of the stream with this label.
    Stream { label: String, enabled: bool },
}

/// The members of a stored stream specification that date its last change.
/// `ChangedAt` is absent on a specification stored before #1091.
#[derive(Debug, Clone, Copy, Deserialize)]
pub struct StreamChangeStamp {
    #[serde(rename = "StreamEnabled")]
    pub enabled: bool,
    #[serde(rename = "ChangedAt", default)]
    pub changed_at: Option<f64>,
}

/// A stream specification as stored: the specification and the epoch seconds
/// of the change that stored it. Every reader of the column parses the
/// specification alone and ignores `ChangedAt`.
#[derive(Debug, Clone, Serialize)]
pub struct StoredStreamSpecification {
    #[serde(flatten)]
    pub specification: extenddb_core::types::StreamSpecification,
    #[serde(rename = "ChangedAt")]
    pub changed_at: f64,
}

/// The member of a stored `provisioned_throughput` record that dates the
/// window its capacity change opened.
#[derive(Debug, Clone, Copy, Default, Deserialize)]
pub struct CapacityStamp {
    #[serde(rename = "WindowUntil", default)]
    pub window_until: Option<f64>,
}

/// What a table row stores about the changes that open a window.
#[derive(Debug, Clone, Copy, Default)]
pub struct WindowStamps<'a> {
    /// The stored `table_class_updates`: whole epoch seconds.
    pub class_updates: Option<&'a str>,
    /// The table's class (`None` is `STANDARD`).
    pub class: Option<&'a str>,
    /// The stored stream specification's stamp.
    pub stream: Option<StreamChangeStamp>,
    /// The table's stream label.
    pub label: Option<&'a str>,
    /// The stored `provisioned_throughput` record's stamp.
    pub capacity: Option<CapacityStamp>,
}

/// Slack for one stored instant read back (seconds): the throughput record
/// and `status_transition_at` hold the same value, to the millisecond.
const SAME_VALUE: f64 = 0.002;

/// Slack for two readings of one clock in one request (seconds), well under
/// the smallest delay the tests run with (0.05 s).
const SAME_INSTANT: f64 = 0.02;

/// The change that opened the window that ends at `until` (epoch seconds, the
/// stored `status_transition_at`) and lasts `delay` seconds, the configured
/// `control_plane_delay_seconds`. The window opened at `until - delay`. A
/// capacity change that set units stores `until` itself, and a stream change
/// stores the instant it was made, so both are matched to the instant. A
/// class change is stored in whole seconds, so it matches a window that
/// opened in its second. Anything else is a capacity change (a `BillingMode`
/// switch alone stores no time).
///
/// shortcut: with a delay under one second, a `BillingMode` switch alone made
/// in the second of an earlier class change reads as the class change; a
/// change of `control_plane_delay_seconds` inside a window misdates it. Both
/// need a stored cause per table, which needs a catalog migration.
///
/// # Errors
///
/// `Internal` when `class_updates` is not a JSON array of epoch seconds.
pub fn window_change(
    stamps: WindowStamps<'_>,
    until: f64,
    delay: f64,
) -> Result<WindowChange, StorageError> {
    let opened = until - delay;
    if stamps
        .capacity
        .and_then(|c| c.window_until)
        .is_some_and(|at| (at - until).abs() <= SAME_VALUE)
    {
        return Ok(WindowChange::Capacity);
    }
    if let (Some(stream), Some(label)) = (stamps.stream, stamps.label)
        && stream
            .changed_at
            .is_some_and(|at| (at - opened).abs() <= SAME_INSTANT)
    {
        return Ok(WindowChange::Stream {
            label: label.to_owned(),
            enabled: stream.enabled,
        });
    }
    let class_at: Option<i64> = stamps
        .class_updates
        .map(serde_json::from_str::<Vec<i64>>)
        .transpose()
        .map_err(|e| StorageError::Internal(format!("table_class_updates: {e}")))?
        .and_then(|updates| updates.last().copied());
    #[allow(clippy::cast_precision_loss)]
    let in_its_second = class_at.is_some_and(|at| {
        let at = at as f64;
        at - SAME_INSTANT <= opened && opened < at + 1.0 + SAME_INSTANT
    });
    Ok(if in_its_second {
        WindowChange::Class(stamps.class.map(str::to_owned))
    } else {
        WindowChange::Capacity
    })
}

/// The refusal of an UpdateTable `input` on table `stored` inside a window
/// that `change` opened, with the service's text: a change of the capacity,
/// then a `TableClass`, then a `StreamSpecification`, then a GSI `Create` or
/// `Delete`. `None` for any other request, which is served
/// (`DeletionProtectionEnabled`, measured 2026-12-24). The order between two
/// such members in one request is not measured.
#[must_use]
pub fn refuse_update_in_window(
    input: &UpdateTableInput,
    stored: &StoredCapacity<'_>,
    change: &WindowChange,
) -> Option<StorageError> {
    let table = &input.table_name;
    let indexes = input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .any(|u| u.create.is_some() || u.delete.is_some());
    // A `ProvisionedThroughput` is refused whatever its units, the stored
    // ones and the ones before the change included (measured 2026-12-24).
    let asked = if input.provisioned_throughput.is_some() || changes_capacity(input, stored) {
        Asked::Capacity
    } else if input.table_class.is_some() {
        Asked::Class
    } else if input.stream_specification.is_some() {
        Asked::Stream
    } else if indexes {
        Asked::Index
    } else {
        return None;
    };
    let text = match change {
        WindowChange::Capacity => match asked {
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
        WindowChange::Class(class) => {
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
/// opened, with the service's text.
#[must_use]
pub fn refuse_delete_in_window(table_name: &str, change: &WindowChange) -> StorageError {
    StorageError::IndexesInUse(match change {
        WindowChange::Stream { .. } => {
            format!("{PREFIX}Cannot delete table while stream is being enabled/disabled.")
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
