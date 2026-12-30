// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `WorkerStore` trait implementation and control plane transition processing.

use futures::future::BoxFuture;

use extenddb_storage::WorkerStore;
use extenddb_storage::error::StorageError;

use crate::PostgresEngine;
use crate::data::LockHolders;
use crate::delete_table::SYNC_DROP_LOCK_TIMEOUT;

impl WorkerStore for PostgresEngine {
    fn process_control_plane_transitions(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, StorageError>> {
        Box::pin(async move {
            // Delegate to the inherent method.
            Self::process_control_plane_transitions(self).await
        })
    }
}

/// How long a lock holder on a `DELETING` table's relations must last for the
/// control plane to skip the drop. A client request served in the window
/// holds them for its own transaction. A snapshot, the backup, an index
/// build or `VACUUM` holds them for as long as it runs. A request whose
/// transaction lasts longer than this, such as a `TransactWriteItems` of 100
/// items or a long `Scan`, also makes a pass skip the drop, so a stream of
/// such requests can delay the drop by seconds.
const HOLDER_RECHECK: std::time::Duration = std::time::Duration::from_millis(50);

/// The statement of `activate_due_tables`: it activates every due `CREATING`
/// table and, in its `gsi_activated` and `vector_activated` CTEs, the GSIs and
/// the vector indexes created with it, and returns the names of the tables.
const ACTIVATE_DUE_TABLES_SQL: &str = r"WITH activated AS (
                UPDATE tables SET table_status = 'ACTIVE', status_transition_at = NULL
                 WHERE table_status = 'CREATING' AND status_transition_at <= NOW()
                 RETURNING table_id, table_name
              ), gsi_activated AS (
                UPDATE indexes SET index_status = 'ACTIVE'
                 WHERE index_status = 'CREATING'
                   AND table_id IN (SELECT table_id FROM activated)
              ), vector_activated AS (
                UPDATE vector_indexes SET index_status = 'ACTIVE'
                 WHERE index_status = 'CREATING' AND backfilling IS NULL
                   AND table_id IN (SELECT table_id FROM activated)
              )
              SELECT table_name FROM activated";

/// What one pass of [`PostgresEngine::control_plane_pass`] did.
pub(crate) struct ControlPlanePass {
    /// `(table_name, transition)` pairs, for the caller's log.
    pub(crate) transitions: Vec<(String, &'static str)>,
    /// `DELETING` rows that were due but still in use in this pass: the
    /// probe found another session holding a lock on one of the table's
    /// relations, or the drop failed in a lock wait
    /// (`data::lock_wait_failed`). The drop succeeds once that session ends.
    /// While this is non-zero the poller keeps polling rather than wait for a
    /// wake, since the holder (a plain transaction, `pg_dump`, a client read
    /// or write) may not be one that wakes it. A drop that failed for any
    /// other reason (a dependent object, a privilege) is not counted: it
    /// would fail again every second, so it is logged and retried at the
    /// poller's normal cadence, the next pass after a wake or the 60 s idle
    /// pass.
    pub(crate) deferred_drops: usize,
}

impl PostgresEngine {
    /// Process pending control plane transitions (H-5).
    ///
    /// Tables in CREATING state whose `status_transition_at` has passed are
    /// moved to ACTIVE. Tables in DELETING state whose transition time has
    /// passed are removed (along with their indexes and tags).
    ///
    /// Called by tests that drive the control plane themselves. Startup
    /// recovery (`workers::recover_control_plane_at_startup`) and the
    /// background poller call `control_plane_pass`, which also reports the
    /// drops this pass had to defer.
    ///
    /// Returns a list of `(table_name, transition)` pairs describing what
    /// changed, so the caller can log meaningful state-change messages (D-4).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database is unreachable or a query fails.
    pub async fn process_control_plane_transitions(
        &self,
    ) -> Result<Vec<(String, &'static str)>, StorageError> {
        Ok(self.control_plane_pass().await?.transitions)
    }

    /// One pass of the control plane: [`Self::process_control_plane_transitions`]
    /// plus the count of `DELETING` rows whose drop was deferred by the lock
    /// timeout ([`ControlPlanePass::deferred_drops`]), which the poller uses
    /// to decide whether to stay active.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError`] if the database is unreachable or a query fails.
    pub(crate) async fn control_plane_pass(&self) -> Result<ControlPlanePass, StorageError> {
        let mut transitions = Vec::new();
        let mut deferred_drops = 0;

        // CREATING → ACTIVE, in its own statement ahead of the drops, so a
        // table that is due is activated at the start of every pass whatever
        // the drops below find.
        for name in self.activate_due_tables().await? {
            transitions.push((name, "CREATING → active"));
        }

        // DELETING → remove row (with tags and data table cleanup).
        //
        // Lock candidate catalog rows while their index ids are collected. The
        // data tables are dropped before the catalog row: if any data DDL
        // fails, the transaction rolls back and the row remains DELETING for
        // the next pass. Once the data transaction commits, deleting the table
        // row cascades its index rows without orphaning data tables.
        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let candidates: Vec<(String, String, String)> = sqlx::query_as(
            r"SELECT table_name, table_arn, table_id FROM tables
               WHERE table_status = 'DELETING' AND status_transition_at <= NOW()
               FOR UPDATE SKIP LOCKED",
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        for (name, arn, table_id) in &candidates {
            let index_ids: Vec<String> =
                sqlx::query_scalar("SELECT index_id FROM indexes WHERE table_id = $1")
                    .bind(table_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            let vector_index_ids: Vec<String> =
                sqlx::query_scalar("SELECT index_id FROM vector_indexes WHERE table_id = $1")
                    .bind(table_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

            let dropped = self
                .drop_unless_held(&mut tx, table_id, &index_ids, &vector_index_ids)
                .await?;
            #[cfg(feature = "test-hooks")]
            self.drop_attempts
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

            match dropped {
                None => {
                    tracing::debug!(
                        "table '{name}' ({table_id}) stays DELETING: a session holds a lock on \
                         its data tables"
                    );
                    deferred_drops += 1;
                    continue;
                }
                Some(Ok(())) => {}
                Some(Err(e)) if crate::data::lock_wait_failed(&e) => {
                    tracing::info!(
                        "table '{name}' ({table_id}) stays DELETING: another session holds or \
                         changes its data tables ({e}); the control plane retries the drop while it waits"
                    );
                    deferred_drops += 1;
                    continue;
                }
                Some(Err(e)) => {
                    tracing::warn!(
                        "could not drop data tables for '{name}' ({table_id}); the table remains \
                         DELETING and the control plane will retry: {e}"
                    );
                    continue;
                }
            }

            // Delete tags explicitly (not covered by CASCADE from tables).
            sqlx::query("DELETE FROM tags WHERE resource_arn = $1")
                .bind(arn)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            // The successful data drop makes it safe to remove the catalog row.
            // CASCADE removes indexes; the stream stays for the retention window.
            crate::deleted_table_streams::keep_deleted_table_stream(&mut tx, table_id)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            sqlx::query("DELETE FROM tables WHERE table_id = $1")
                .bind(table_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            transitions.push((name.clone(), "DELETING → deleted"));
        }

        tx.commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        // The removed tables' shards, and any a DeleteTable left open.
        if let Err(e) = self.close_open_deleted_table_shards().await {
            tracing::warn!("closing the stream shards of deleted tables failed: {e}");
        }

        Ok(ControlPlanePass {
            transitions,
            deferred_drops,
        })
    }

    /// Moves every `CREATING` table whose `status_transition_at` has passed
    /// to `ACTIVE` and returns their names. The GSIs and the vector indexes
    /// created with such a table (`backfilling` NULL) become `ACTIVE` in the
    /// same statement, so the table and its indexes change in one write.
    /// `UpdateTable` adds no index to a `CREATING` table, so every `CREATING`
    /// GSI of such a table was created with it. `DescribeTable` reads
    /// `tables`, `indexes` and `vector_indexes` from one snapshot
    /// (`build_table_description`), so it reports both before this statement
    /// or both after it.
    async fn activate_due_tables(&self) -> Result<Vec<String>, StorageError> {
        let activated: Vec<(String,)> = sqlx::query_as(ACTIVATE_DUE_TABLES_SQL)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Ok(activated.into_iter().map(|(name,)| name).collect())
    }

    /// Drops a `DELETING` table's data tables unless another session holds a
    /// lock on one of them past [`HOLDER_RECHECK`]. `None` means the probes
    /// found one held and nothing was tried; `Some` carries the drop's result.
    async fn drop_unless_held(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        table_id: &str,
        index_ids: &[String],
        vector_index_ids: &[String],
    ) -> Result<Option<Result<(), sqlx::Error>>, StorageError> {
        // A table snapshot, the in-catalog backup, an index build or
        // `VACUUM` holds a lock on the table's relations for as long as it
        // runs, and a `DROP` would wait for it. So the drop is not tried
        // while another session holds any lock on them (on the connection
        // this pass holds when catalog and data share a pool, as in
        // `DeleteTable`), and a held table is skipped without a lock wait. A
        // pass therefore costs two probes per held table rather than a lock
        // wait per held table, and a table whose holder has ended is dropped
        // at the next pass, about `active_poll` after the release however
        // many other tables are held.
        //
        // The client requests served while the row is `DELETING` lock the
        // relations too, each for its own transaction, and a steady stream of
        // them holds a lock at every instant. So a holder skips the drop only
        // when the second probe, `HOLDER_RECHECK` after the first, finds the
        // same transaction. A request whose transaction spans both probes
        // skips it as well, so requests longer than `HOLDER_RECHECK` can
        // delay the drop by seconds, to a later pass. Otherwise the drop is
        // tried: it waits for the requests in flight, and the requests after
        // it queue behind its lock and then find the table gone.
        let relations = crate::data::table_storage_relations(table_id, index_ids, vector_index_ids);
        let first = self.storage_holders(tx, &relations).await?;
        if !first.is_empty() {
            tokio::time::sleep(HOLDER_RECHECK).await;
            let second = self.storage_holders(tx, &relations).await?;
            if second.iter().any(|holder| first.contains(holder)) {
                return Ok(None);
            }
        }
        // A table the probe found free is dropped under the same budget
        // as DeleteTable's drops: a holder that took its lock after the
        // probe, or a claim in flight on the table's queue rows, costs
        // this pass at most `SYNC_DROP_LOCK_TIMEOUT`. See
        // `drop_table_storage` for why the queue is stopped before
        // anything is dropped. Any failure leaves the catalog row
        // DELETING. A lock wait is counted, so the poller keeps retrying
        // every `active_poll` until the holder is gone rather than waiting
        // for a wake that only a snapshot stream or the backup sends; any
        // other failure is not (`ControlPlanePass`).
        Ok(Some(
            Self::drop_table_storage(
                &self.data_pool,
                table_id,
                index_ids,
                vector_index_ids,
                SYNC_DROP_LOCK_TIMEOUT,
            )
            .await,
        ))
    }

    /// The transactions holding any lock on `relations`
    /// ([`crate::data::storage_holders`]), read on this pass's connection
    /// when catalog and data share a pool, as `DeleteTable` reads them.
    async fn storage_holders(
        &self,
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        relations: &[String],
    ) -> Result<Vec<String>, StorageError> {
        let relations = relations.to_vec();
        if self.shared_data_pool {
            crate::data::storage_holders(&mut **tx, relations, LockHolders::Any).await
        } else {
            crate::data::storage_holders(&self.data_pool, relations, LockHolders::Any).await
        }
        .map_err(|e| StorageError::Internal(e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::ACTIVATE_DUE_TABLES_SQL;

    /// The GSIs of the tables the statement activates turn `ACTIVE` in a CTE
    /// of that statement, so a `DescribeTable` reads them in the status of the
    /// table.
    #[test]
    fn the_activation_statement_activates_the_gsis_of_the_activated_tables() {
        let sql = ACTIVATE_DUE_TABLES_SQL
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(
            sql.starts_with("WITH activated AS ( UPDATE tables SET table_status = 'ACTIVE'"),
            "{sql}"
        );
        assert!(
            sql.contains(
                "gsi_activated AS ( UPDATE indexes SET index_status = 'ACTIVE' \
                 WHERE index_status = 'CREATING' AND table_id IN (SELECT table_id FROM activated) )"
            ),
            "{sql}"
        );
    }
}
