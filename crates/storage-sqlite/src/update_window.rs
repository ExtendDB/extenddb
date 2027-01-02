// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    CapacityStamp, StreamChangeStamp, WindowChange, WindowStamps, window_change,
};

use crate::store::SqliteEngine;

impl SqliteEngine {
    /// The change that opened the `UPDATING` window of the ACTIVE table
    /// `table_id`, or `None` when the table is outside one. Read inside the
    /// caller's write transaction, so the answer holds for its writes.
    pub(crate) async fn window_change(
        conn: &mut sqlx::SqliteConnection,
        table_id: &str,
    ) -> Result<Option<WindowChange>, StorageError> {
        let internal = |e: sqlx::Error| StorageError::Internal(e.to_string());
        #[allow(clippy::type_complexity)]
        let row: Option<(
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        )> = sqlx::query_as(
            "SELECT status_transition_at, table_class, \
             stream_specification, stream_label, provisioned_throughput FROM tables \
             WHERE table_id = ? AND table_status = 'ACTIVE'",
        )
        .bind(table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?;
        let Some((at, class, spec, label, capacity)) = row else {
            return Ok(None);
        };
        let Some(until) = crate::table_helpers::parse_transition_at(at.as_deref())?
            .filter(|at| *at > time::OffsetDateTime::now_utc())
        else {
            return Ok(None);
        };
        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT index_name FROM indexes WHERE table_id = ? AND index_type = 'GSI'",
        )
        .bind(table_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(internal)?;
        let stream: Option<StreamChangeStamp> = spec
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?;
        let capacity: Option<CapacityStamp> = capacity
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("provisioned_throughput: {e}")))?;
        let stamps = WindowStamps {
            class: class.as_deref(),
            stream,
            label: label.as_deref(),
            capacity,
            indexes: &indexes,
        };
        #[allow(clippy::cast_precision_loss)]
        let until = until.unix_timestamp_nanos() as f64 / 1e9;
        Ok(Some(window_change(stamps, until)))
    }
}
