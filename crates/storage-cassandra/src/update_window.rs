// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use cdrs_tokio::types::{IntoRustByName, rows::Row};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    CapacityStamp, StreamChangeStamp, WindowChange, WindowStamps, window_change,
};

use crate::CassandraEngine;

impl CassandraEngine {
    /// The change that opened the `UPDATING` window of the table whose
    /// `tables` row is `row`, or `None` when the table is outside one.
    pub(crate) async fn window_change(
        &self,
        row: &Row,
    ) -> Result<Option<WindowChange>, StorageError> {
        let at: Option<i64> = row
            .get_by_name("status_transition_at")
            .map_err(|e| StorageError::Internal(format!("Parse status_transition_at: {e}")))?;
        let status: Option<String> = row.get_by_name("table_status").ok().flatten();
        let now_millis = chrono::Utc::now().timestamp_millis();
        let Some(until) = at.filter(|at| status.as_deref() == Some("ACTIVE") && *at > now_millis)
        else {
            return Ok(None);
        };
        let column = |name: &str| -> Option<String> { row.get_by_name(name).ok().flatten() };
        let stream: Option<StreamChangeStamp> = column("stream_specification")
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?;
        let capacity: Option<CapacityStamp> = column("provisioned_throughput")
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("provisioned_throughput: {e}")))?;
        let class_updates = column("table_class_updates");
        let class = column("table_class");
        let label = column("stream_label");
        let stamps = WindowStamps {
            class_updates: class_updates.as_deref(),
            class: class.as_deref(),
            stream,
            label: label.as_deref(),
            capacity,
        };
        window_change(
            stamps,
            crate::cassandra_util::millis_to_seconds_f64(until),
            self.control_plane_delay_secs().await,
        )
        .map(Some)
    }
}
