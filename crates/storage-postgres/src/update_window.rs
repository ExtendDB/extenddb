// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    CapacityStamp, StreamChangeStamp, WindowChange, WindowStamps, window_change,
};

use crate::PostgresEngine;

impl PostgresEngine {
    /// The change that opened the `UPDATING` window of the ACTIVE table
    /// `table_id`, or `None` when the table is outside one, on the database
    /// clock that wrote the stored times. Read inside the caller's
    /// transaction, which holds the table row lock.
    pub(crate) async fn window_change(
        conn: &mut sqlx::PgConnection,
        table_id: &str,
    ) -> Result<Option<WindowChange>, StorageError> {
        let internal = |e: sqlx::Error| StorageError::Internal(e.to_string());
        #[allow(clippy::type_complexity)]
        let row: Option<(
            f64,
            Option<String>,
            Option<String>,
            Option<serde_json::Value>,
            Option<String>,
            Option<serde_json::Value>,
        )> = sqlx::query_as(
            "SELECT EXTRACT(EPOCH FROM status_transition_at)::FLOAT8, table_class, \
             table_class_updates, stream_specification, stream_label, provisioned_throughput \
             FROM tables \
             WHERE table_id = $1 AND table_status = 'ACTIVE' AND status_transition_at > NOW()",
        )
        .bind(table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?;
        let Some((until, class, class_updates, spec, label, capacity)) = row else {
            return Ok(None);
        };
        let delay = Self::control_plane_delay_secs(conn).await?;
        let stream: Option<StreamChangeStamp> = spec
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?;
        let capacity: Option<CapacityStamp> = capacity
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("provisioned_throughput: {e}")))?;
        let stamps = WindowStamps {
            class_updates: class_updates.as_deref(),
            class: class.as_deref(),
            stream,
            label: label.as_deref(),
            capacity,
        };
        window_change(stamps, until, delay).map(Some)
    }
}
