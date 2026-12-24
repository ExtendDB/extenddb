// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use bson::Document;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{StreamChangeStamp, WindowChange, window_change};

use crate::MongoEngine;

impl MongoEngine {
    /// The change that opened the `UPDATING` window of the table whose
    /// catalog document is `table`, or `None` when the table is outside one.
    pub(crate) async fn window_change(
        &self,
        table: &Document,
    ) -> Result<Option<WindowChange>, StorageError> {
        let now = bson::DateTime::now();
        let in_window = table.get_str("table_status").ok() == Some("ACTIVE")
            && table
                .get_datetime("status_transition_at")
                .is_ok_and(|at| *at > now);
        if !in_window {
            return Ok(None);
        }
        let stream: Option<StreamChangeStamp> = match table.get("stream_specification") {
            None | Some(bson::Bson::Null) => None,
            Some(spec) => Some(
                bson::from_bson(spec.clone())
                    .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?,
            ),
        };
        #[allow(clippy::cast_precision_loss)]
        window_change(
            table.get_str("table_class_updates").ok(),
            table.get_str("table_class").ok(),
            stream,
            table.get_str("stream_label").ok(),
            now.timestamp_millis() as f64 / 1000.0,
            self.control_plane_delay_seconds().await,
        )
        .map(Some)
    }
}
