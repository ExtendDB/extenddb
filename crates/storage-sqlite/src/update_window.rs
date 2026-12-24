// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use extenddb_core::types::epoch_seconds_now;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{StreamChangeStamp, WindowChange, window_change};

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
            "SELECT status_transition_at, table_class, table_class_updates, \
             stream_specification, stream_label FROM tables \
             WHERE table_id = ? AND table_status = 'ACTIVE'",
        )
        .bind(table_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(internal)?;
        let Some((at, class, class_updates, spec, label)) = row else {
            return Ok(None);
        };
        let in_window = crate::table_helpers::parse_transition_at(at.as_deref())?
            .is_some_and(|at| at > time::OffsetDateTime::now_utc());
        if !in_window {
            return Ok(None);
        }
        let delay = Self::control_plane_delay_secs(conn).await?;
        let stream: Option<StreamChangeStamp> = spec
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?;
        window_change(
            class_updates.as_deref(),
            class.as_deref(),
            stream,
            label.as_deref(),
            epoch_seconds_now(),
            delay,
        )
        .map(Some)
    }
}
