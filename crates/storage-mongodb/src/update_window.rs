// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The change that opened a table's `UPDATING` window.

use bson::{Document, doc};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    CapacityStamp, StreamChangeStamp, WindowChange, WindowStamps, window_change,
};
use futures::TryStreamExt;

use crate::MongoEngine;

impl MongoEngine {
    /// The change that opened the `UPDATING` window of the table whose
    /// catalog document is `table`, or `None` when the table is outside one.
    pub(crate) async fn window_change(
        &self,
        table: &Document,
    ) -> Result<Option<WindowChange>, StorageError> {
        let now = bson::DateTime::now();
        let until = table
            .get_datetime("status_transition_at")
            .ok()
            .copied()
            .filter(|at| table.get_str("table_status").ok() == Some("ACTIVE") && *at > now);
        let Some(until) = until else {
            return Ok(None);
        };
        let stamp = |field: &str| -> Option<bson::Bson> {
            table.get(field).filter(|b| b.as_null().is_none()).cloned()
        };
        let stream: Option<StreamChangeStamp> = stamp("stream_specification")
            .map(bson::from_bson)
            .transpose()
            .map_err(|e| StorageError::Internal(format!("stream_specification: {e}")))?;
        // Read leniently: the description reads the same value on its own.
        let capacity: Option<CapacityStamp> =
            stamp("provisioned_throughput").and_then(|b| bson::from_bson(b).ok());
        let table_id = table.get_str("table_id").unwrap_or_default();
        let mut cursor = self
            .catalog_db
            .collection::<Document>("indexes")
            .find(doc! { "_id.table_id": table_id, "index_type": "GSI" })
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let mut indexes = Vec::new();
        while let Some(index) = cursor
            .try_next()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?
        {
            if let Ok(id) = index.get_document("_id")
                && let Ok(name) = id.get_str("index_name")
            {
                indexes.push(name.to_owned());
            }
        }
        let stamps = WindowStamps {
            class: table.get_str("table_class").ok(),
            stream,
            label: table.get_str("stream_label").ok(),
            capacity,
            indexes: &indexes,
        };
        Ok(Some(window_change(
            stamps,
            crate::backup_catalog::datetime_epoch_secs(until),
        )))
    }
}
