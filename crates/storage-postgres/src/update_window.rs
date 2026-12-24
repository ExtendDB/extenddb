// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use extenddb_storage::error::StorageError;
use extenddb_storage::util::{StreamChangeStamp, WindowChange, window_change};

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
        )> = sqlx::query_as(
            "SELECT EXTRACT(EPOCH FROM NOW())::FLOAT8, table_class, table_class_updates, \
             stream_specification, stream_label FROM tables \
             WHERE table_id = $1 AND table_status = 'ACTIVE' AND status_transition_at > NOW()",
        )
        .bind(table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?;
        let Some((now, class, class_updates, spec, label)) = row else {
            return Ok(None);
        };
        let delay = Self::control_plane_delay_secs(conn).await?;
        let stream: Option<StreamChangeStamp> = spec
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?;
        window_change(
            class_updates.as_deref(),
            class.as_deref(),
            stream,
            label.as_deref(),
            now,
            delay,
        )
        .map(Some)
    }
}
