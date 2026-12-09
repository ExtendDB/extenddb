// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL repair marker a claimed write records before it runs as several
//! batches (`write_effects::run_claimed_write`).
//!
//! The marker is a row of `ttl_repair_inflight`, the table the TTL worker
//! scans on every pass (`ttl_worker::reconcile_inflight_repairs_once`): while
//! it stands, the worker reconciles the key's TTL queue row from the item at
//! `LOCAL_QUORUM`. The write hands it to the ordinary reconciliation outbox
//! once its batches have run, whether they landed or one failed, so the queue
//! row is reconciled once more against the state the write left. A write that
//! never hands it over (the process stopped) leaves a marker that expires
//! after [`SPLIT_WRITE_MARKER_SECONDS`], so it costs the worker a bounded
//! number of passes instead of one per pass for good.

use extenddb_core::types::TableKeyInfo;
use extenddb_storage::error::StorageError;

use super::ttl::TTL_SHARDS;
use crate::CassandraEngine;
use crate::cassandra_util::PolicySession as _;

/// How long a marker a write did not hand over stands. Well past the request
/// claim (`TTL_REQUEST_CLAIM_SECONDS`, 120 s), after which no batch of the
/// write can still be sent, and past Cassandra's replay of a logged batch whose
/// coordinator timed out.
pub(super) const SPLIT_WRITE_MARKER_SECONDS: u32 = 3_600;

/// A marker recorded for one claimed split write.
#[must_use = "a split write hands its marker over once its batches have run"]
pub(super) struct SplitWriteMarker {
    worker_partition: i32,
    repair_id: uuid::Uuid,
    table_id: String,
    account_id: String,
    table_name: String,
    key_data: String,
}

impl CassandraEngine {
    /// Record the marker for the key `key_data` (the TTL entry's key JSON) at
    /// `LOCAL_QUORUM`, with its partition's registry row, in one logged batch
    /// of two small rows.
    pub(super) async fn record_split_write_marker(
        &self,
        keyspace: &str,
        key_info: &TableKeyInfo,
        generation: uuid::Uuid,
        key_data: &str,
    ) -> Result<SplitWriteMarker, StorageError> {
        let worker_partition = (crc32fast::hash(key_data.as_bytes()) % TTL_SHARDS as u32) as i32;
        let repair_id = uuid::Uuid::new_v4();
        let batch = crate::cassandra_util::batch()
            .add_query(
                format!(
                    "INSERT INTO {keyspace}.ttl_repair_inflight_partitions \
                     (worker_partition) VALUES (?)"
                ),
                cdrs_tokio::query_values!(worker_partition),
            )
            .add_query(
                format!(
                    "INSERT INTO {keyspace}.ttl_repair_inflight \
                     (worker_partition, repair_id, table_id, account_id, table_name, generation, \
                      key_data, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, toTimestamp(now())) \
                     USING TTL {SPLIT_WRITE_MARKER_SECONDS}"
                ),
                cdrs_tokio::query_values!(
                    worker_partition,
                    cdrs_tokio::types::value::Bytes::new(repair_id.as_bytes().to_vec()),
                    key_info.table_id.as_str(),
                    key_info.account_id.as_str(),
                    key_info.table_name.as_str(),
                    cdrs_tokio::types::value::Bytes::new(generation.as_bytes().to_vec()),
                    key_data
                ),
            )
            .build()
            .map_err(|error| {
                StorageError::Internal(format!("Build split write marker: {error}"))
            })?;
        self.session.run_batch(batch).await.map_err(|error| {
            StorageError::Internal(format!("Record split write marker: {error}"))
        })?;
        Ok(SplitWriteMarker {
            worker_partition,
            repair_id,
            table_id: key_info.table_id.clone(),
            account_id: key_info.account_id.clone(),
            table_name: key_info.table_name.clone(),
            key_data: key_data.to_owned(),
        })
    }
}

impl SplitWriteMarker {
    /// Write an ordinary outbox row for the key, then delete the marker. A
    /// failure leaves the marker until it expires, which repeats a reconcile
    /// and changes nothing.
    pub(super) async fn hand_over(self, engine: &CassandraEngine, keyspace: &str) {
        let outbox = crate::cassandra_util::execute::<StorageError>(
            &engine.session,
            &format!(
                "INSERT INTO {keyspace}.ttl_reconcile_pending \
                 (worker_partition, id, table_id, account_id, table_name, key_data) \
                 VALUES (?, now(), ?, ?, ?, ?)"
            ),
            cdrs_tokio::query_values!(
                self.worker_partition,
                self.table_id.as_str(),
                self.account_id.as_str(),
                self.table_name.as_str(),
                self.key_data.as_str()
            ),
            "split write marker outbox",
        )
        .await;
        let result = match outbox {
            Ok(()) => {
                crate::cassandra_util::execute::<StorageError>(
                    &engine.session,
                    &format!(
                        "DELETE FROM {keyspace}.ttl_repair_inflight \
                         WHERE worker_partition = ? AND repair_id = ?"
                    ),
                    cdrs_tokio::query_values!(
                        self.worker_partition,
                        cdrs_tokio::types::value::Bytes::new(self.repair_id.as_bytes().to_vec())
                    ),
                    "split write marker delete",
                )
                .await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            tracing::warn!(
                table = %self.table_name,
                "split write marker not handed over; it stands until it expires: {error}"
            );
        }
    }
}
