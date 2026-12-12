// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The streams of deleted tables; see the parent module.

use extenddb_core::types::{StreamSpecification, StreamViewType};

use super::{ShardRow, TableStreamRow, table_streams};

const DELETED: &str = "DELETED";

/// The row of a deleted table that had a stream, as a backend keeps it after
/// DeleteTable until the retention window passes. The service keeps such a
/// stream describable, listed and readable, `DISABLED` with every shard
/// closed (measured 2026-12-04, for a stream disabled before the delete and
/// for one still enabled). The specification is stored disabled, so
/// [`stream_status`](super::stream_status) answers `DISABLED` and a legacy stream keeps its view
/// type.
#[must_use]
pub fn deleted_table_row(
    table_name: String,
    table_id: String,
    stream_label: String,
    view_type: Option<StreamViewType>,
) -> TableStreamRow {
    TableStreamRow {
        table_name,
        table_id,
        table_status: DELETED.to_owned(),
        stream_label: Some(stream_label),
        stream_specification: Some(StreamSpecification {
            stream_enabled: false,
            stream_view_type: view_type,
        }),
    }
}

/// The table, among the rows that carry a stream ARN's table name (the live
/// table first, then deleted ones), that has the stream `label`. `None` when
/// none of them has it.
#[must_use]
pub fn table_with_stream<'a, K>(
    candidates: &'a [(TableStreamRow, K)],
    shards: &[ShardRow],
    label: &str,
) -> Option<&'a (TableStreamRow, K)> {
    candidates
        .iter()
        .find(|(t, _)| table_streams(t, shards).iter().any(|s| s.label == label))
}

/// Drop the deleted rows that share a table id with a live row. A backend
/// that writes the deleted row before it removes the table row (Cassandra)
/// can hold both for a table whose removal failed; that table is live, and
/// its streams are listed and described once.
pub fn without_shadowed_deleted<T>(rows: &mut Vec<T>, row: impl Fn(&T) -> &TableStreamRow) {
    let live: Vec<String> = rows
        .iter()
        .map(&row)
        .filter(|t| t.table_status != DELETED)
        .map(|t| t.table_id.clone())
        .collect();
    rows.retain(|r| {
        let t = row(r);
        t.table_status != DELETED || !live.contains(&t.table_id)
    });
}
