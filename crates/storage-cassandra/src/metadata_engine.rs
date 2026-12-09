// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `MetadataEngine` trait implementation for `CassandraEngine`.

use crate::cassandra_util::PolicySession as _;
use crate::cassandra_util::Stmt;
use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{Item, Tag, TimeToLiveDescription, TimeToLiveStatus};
use extenddb_storage::MetadataEngine;
use extenddb_storage::error::StorageError;
use futures::future::BoxFuture;

use crate::CassandraEngine;

/// Bounded retries for a TTL lifecycle change that collides with a sweep lease.
const TTL_CONTROL_MAX_RETRIES: u32 = 4;
const TTL_CONTROL_RETRY_DELAY_MS: u64 = 25;

/// Durable resume point for the TTL enable backfill, stored per table in the
/// catalog as JSON. `generation` pins it to one enable cycle: a cursor left
/// behind by a retired generation must never seed a resume for the next one.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TtlBackfillCursor {
    /// Hyphenated UUID string (the local `uuid` dependency has no serde
    /// feature, so the generation travels in its display form).
    pub generation: String,
    pub last_key: extenddb_core::types::Item,
}

impl CassandraEngine {
    /// How long a cached TTL configuration may serve the write path. The
    /// staleness is safe in both directions because the audit exists; see the
    /// cache field docs on the engine.
    const TTL_CONFIG_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(5);

    pub(crate) async fn ttl_config_for_table(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<crate::data::ttl::TtlConfig>, StorageError> {
        let cache_key = (account_id.to_owned(), table_name.to_owned());
        if let Some((fetched_at, config)) = self
            .ttl_config_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&cache_key)
            && fetched_at.elapsed() < Self::TTL_CONFIG_CACHE_TTL
        {
            return Ok(config.clone());
        }
        let epoch_before = self
            .ttl_config_cache_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        let config = self.read_ttl_config(account_id, table_name).await?;
        let mut cache = self
            .ttl_config_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Opportunistic pruning keeps the map bounded by the live table count.
        cache.retain(|_, (fetched_at, _)| fetched_at.elapsed() < Self::TTL_CONFIG_CACHE_TTL);
        // An invalidation that ran while we were reading means this value may
        // predate a durable lifecycle change: serve it once, do not cache it.
        if self
            .ttl_config_cache_epoch
            .load(std::sync::atomic::Ordering::Acquire)
            == epoch_before
        {
            cache.insert(cache_key, (std::time::Instant::now(), config.clone()));
        }
        Ok(config)
    }

    /// Drop the cached configuration for one table, so the host that issued a
    /// lifecycle change observes it immediately. Other hosts converge within
    /// the cache TTL.
    pub(crate) fn invalidate_ttl_config_cache(&self, account_id: &str, table_name: &str) {
        self.ttl_config_cache_epoch
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.ttl_config_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&(account_id.to_owned(), table_name.to_owned()));
    }

    /// Read TTL configuration from the catalog, not from the cache that
    /// [`Self::ttl_config_for_table`] serves, for an authoritative absence
    /// decision. Durable repair records must not be discharged from a cached
    /// value that still reports TTL disabled or an old generation.
    pub(crate) async fn ttl_config_for_table_quorum(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<crate::data::ttl::TtlConfig>, StorageError> {
        self.read_ttl_config(account_id, table_name).await
    }

    /// The catalog read behind both TTL configuration reads, so the legacy
    /// null-generation adoption cannot drift between them. An applied
    /// adoption LWT is already authoritative (Paxos), so no re-read is needed
    /// in that arm; a lost adoption race re-reads to pick up the winner.
    async fn read_ttl_config(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<crate::data::ttl::TtlConfig>, StorageError> {
        let query = format!(
            "SELECT ttl_attribute, ttl_generation FROM {}.tables \
             WHERE account_id = ? AND table_name = ?",
            self.catalog_keyspace()
        );
        let read = |context: &'static str| {
            let query = query.clone();
            async move {
                let rows = crate::cassandra_util::query_rows(
                    &self.session,
                    &query,
                    cdrs_tokio::query_values!(account_id, table_name),
                    context,
                )
                .await?;
                Ok::<_, StorageError>(rows.into_iter().next())
            }
        };
        let parse = |row: &cdrs_tokio::types::rows::Row| {
            let attribute: Option<String> = row.get_by_name("ttl_attribute").ok().flatten();
            let generation: Option<uuid::Uuid> = row.get_by_name("ttl_generation").ok().flatten();
            (attribute, generation)
        };

        let Some(row) = read("ttl_config_for_table").await? else {
            return Ok(None);
        };
        let (attribute, generation) = parse(&row);
        let Some(attribute) = attribute else {
            return Ok(None);
        };
        if let Some(generation) = generation {
            return Ok(Some(crate::data::ttl::TtlConfig {
                attribute,
                generation,
            }));
        }

        // Legacy row with an attribute but no generation: adopt one via LWT.
        let generation = uuid::Uuid::new_v4();
        let adopt = format!(
            "UPDATE {}.tables SET ttl_generation = ?, ttl_index_ready = false \
             WHERE account_id = ? AND table_name = ? \
             IF ttl_attribute = ? AND ttl_generation = null",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &adopt,
            cdrs_tokio::query_values!(
                cdrs_tokio::types::value::Bytes::new(generation.as_bytes().to_vec()),
                account_id,
                table_name,
                attribute.as_str()
            ),
        )
        .await?;
        if metadata_lwt_applied(&result)? {
            return Ok(Some(crate::data::ttl::TtlConfig {
                attribute,
                generation,
            }));
        }

        // Lost the adoption race; re-read to pick up the winner's generation.
        let row = read("ttl_config_for_table_recheck").await?;
        Ok(row.and_then(|row| {
            let (attribute, generation) = parse(&row);
            attribute
                .zip(generation)
                .map(|(attribute, generation)| crate::data::ttl::TtlConfig {
                    attribute,
                    generation,
                })
        }))
    }

    pub(crate) async fn clear_ttl_entries_for_table_id(
        &self,
        account_id: &str,
        table_id: &str,
    ) -> Result<(), StorageError> {
        crate::data::ttl::clear_ttl_entries(self, &self.account_keyspace(account_id), table_id)
            .await
    }

    #[doc(hidden)]
    pub async fn acquire_current_ttl_sweep_lease(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<uuid::Uuid>, StorageError> {
        let Some(config) = self.ttl_config_for_table(account_id, table_name).await? else {
            return Ok(None);
        };
        self.acquire_ttl_sweep_lease(account_id, table_name, &config)
            .await
    }

    pub(crate) async fn acquire_ttl_control_lease(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<uuid::Uuid>, StorageError> {
        let owner = uuid::Uuid::new_v4();
        let query = format!(
            "UPDATE {}.tables USING TTL 900 SET ttl_sweep_owner = ? \
             WHERE account_id = ? AND table_name = ? IF ttl_sweep_owner = null \
             AND table_status = 'ACTIVE'",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                cdrs_tokio::types::value::Bytes::new(owner.as_bytes().to_vec()),
                account_id,
                table_name
            ),
        )
        .await?;
        Ok(metadata_lwt_applied(&result)?.then_some(owner))
    }
    pub(crate) async fn acquire_ttl_sweep_lease(
        &self,
        account_id: &str,
        table_name: &str,
        config: &crate::data::ttl::TtlConfig,
    ) -> Result<Option<uuid::Uuid>, StorageError> {
        let owner = uuid::Uuid::new_v4();
        let query = format!(
            "UPDATE {}.tables USING TTL 900 SET ttl_sweep_owner = ? \
             WHERE account_id = ? AND table_name = ? IF ttl_sweep_owner = null \
             AND ttl_attribute = ? AND ttl_generation = ? AND ttl_index_ready = true",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                cdrs_tokio::types::value::Bytes::new(owner.as_bytes().to_vec()),
                account_id,
                table_name,
                config.attribute.as_str(),
                cdrs_tokio::types::value::Bytes::new(config.generation.as_bytes().to_vec())
            ),
        )
        .await?;
        Ok(metadata_lwt_applied(&result)?.then_some(owner))
    }

    pub(crate) async fn renew_ttl_sweep_lease(
        &self,
        account_id: &str,
        table_name: &str,
        config: &crate::data::ttl::TtlConfig,
        owner: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        let query = format!(
            "UPDATE {}.tables USING TTL 900 SET ttl_sweep_owner = ? \
             WHERE account_id = ? AND table_name = ? IF ttl_sweep_owner = ? \
             AND ttl_attribute = ? AND ttl_generation = ? AND ttl_index_ready = true",
            self.catalog_keyspace()
        );
        let owner_bytes = cdrs_tokio::types::value::Bytes::new(owner.as_bytes().to_vec());
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                owner_bytes.clone(),
                account_id,
                table_name,
                owner_bytes,
                config.attribute.as_str(),
                cdrs_tokio::types::value::Bytes::new(config.generation.as_bytes().to_vec())
            ),
        )
        .await?;
        metadata_lwt_applied(&result)
    }

    #[doc(hidden)]
    pub async fn release_ttl_sweep_lease(
        &self,
        account_id: &str,
        table_name: &str,
        owner: uuid::Uuid,
    ) -> Result<(), StorageError> {
        let query = format!(
            "UPDATE {}.tables SET ttl_sweep_owner = null \
             WHERE account_id = ? AND table_name = ? IF ttl_sweep_owner = ?",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                account_id,
                table_name,
                cdrs_tokio::types::value::Bytes::new(owner.as_bytes().to_vec())
            ),
        )
        .await?;
        let _ = metadata_lwt_applied(&result)?;
        Ok(())
    }

    pub(crate) async fn pending_ttl_cleanups(
        &self,
    ) -> Result<Vec<(String, String, String, uuid::Uuid)>, StorageError> {
        let mut pending = Vec::new();
        for account_id in self.account_ids().await? {
            let query = format!(
                "SELECT table_name, table_id, ttl_cleanup_generation FROM {}.tables \
                 WHERE account_id = ?",
                self.catalog_keyspace()
            );
            let rows = crate::cassandra_util::query_rows(
                &self.session,
                &query,
                cdrs_tokio::query_values!(account_id.as_str()),
                "pending_ttl_cleanups",
            )
            .await?;
            for row in rows {
                let generation: Option<uuid::Uuid> =
                    row.get_by_name("ttl_cleanup_generation").ok().flatten();
                if let Some(generation) = generation {
                    pending.push((
                        account_id.clone(),
                        crate::cassandra_util::get_column(
                            &row,
                            "table_name",
                            "pending_ttl_cleanups",
                        )?,
                        crate::cassandra_util::get_column(
                            &row,
                            "table_id",
                            "pending_ttl_cleanups",
                        )?,
                        generation,
                    ));
                }
            }
        }
        Ok(pending)
    }

    /// Finish retiring a TTL generation.
    ///
    /// Drains any work that was already claimed when the generation was retired,
    /// then removes the generation's `PENDING` rows. The
    /// `ttl_cleanup_generation` marker is cleared only once nothing is left, so
    /// a partial pass is retried by the worker instead of stranding durable
    /// state.
    pub(crate) async fn complete_ttl_cleanup(
        &self,
        account_id: &str,
        table_name: &str,
        table_id: &str,
        generation: uuid::Uuid,
    ) -> Result<(), StorageError> {
        crate::ttl_worker::drain_retired_generation(self, account_id, table_name, generation)
            .await?;
        let fully_drained = crate::data::ttl::clear_ttl_generation(
            self,
            &self.account_keyspace(account_id),
            table_id,
            generation,
        )
        .await?;
        if !fully_drained {
            tracing::info!(
                table = %table_name,
                "TTL generation cleanup still has in-flight work; will retry"
            );
            return Ok(());
        }
        let query = format!(
            "UPDATE {}.tables SET ttl_cleanup_generation = null \
             WHERE account_id = ? AND table_name = ? IF ttl_cleanup_generation = ?",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                account_id,
                table_name,
                cdrs_tokio::types::value::Bytes::new(generation.as_bytes().to_vec())
            ),
        )
        .await?;
        let _ = metadata_lwt_applied(&result)?;
        Ok(())
    }

    /// Read the current item for a key, but only when the table has TTL enabled.
    ///
    /// Used by the transaction commit path to capture the pre-commit image it
    /// needs in order to retire the item's previous expiration entry.
    pub(crate) async fn pre_commit_ttl_image(
        &self,
        key_info: &extenddb_core::types::TableKeyInfo,
        key: &Item,
    ) -> Result<Option<Item>, StorageError> {
        if self
            .ttl_config_for_table(&key_info.account_id, &key_info.table_name)
            .await?
            .is_none()
        {
            return Ok(None);
        }
        self.get_item_quorum(key_info, key).await
    }

    /// Move an item's expiration entry from the queue key implied by `old` to
    /// the one implied by `new`.
    ///
    /// A stale entry is only removed while it is still `PENDING`. If expiration
    /// work has already claimed it, the claim is left alone: the worker
    /// revalidates the item image and retires its own work.
    pub(crate) async fn reconcile_ttl_transition(
        &self,
        key_info: &extenddb_core::types::TableKeyInfo,
        old: Option<&Item>,
        new: Option<&Item>,
    ) -> Result<(), StorageError> {
        let Some(config) = self
            .ttl_config_for_table(&key_info.account_id, &key_info.table_name)
            .await?
        else {
            return Ok(());
        };
        let account_keyspace = self.account_keyspace(&key_info.account_id);
        let old_entry = old
            .map(|item| crate::data::ttl::entry_for_item(key_info, item, &config.attribute))
            .transpose()?
            .flatten();
        let new_entry = new
            .map(|item| crate::data::ttl::entry_for_item(key_info, item, &config.attribute))
            .transpose()?
            .flatten();

        if let Some(old_entry) = old_entry.filter(|old| Some(old) != new_entry.as_ref()) {
            crate::data::ttl::retire_pending_ttl_work(
                self,
                &account_keyspace,
                key_info,
                config.generation,
                &old_entry,
            )
            .await?;
        }
        if let Some(new_entry) = new_entry {
            crate::data::ttl::insert_ttl_entry(
                self,
                &account_keyspace,
                &key_info.table_id,
                config.generation,
                &new_entry,
            )
            .await?;
        }
        Ok(())
    }

    /// [`Self::reconcile_ttl_item`] for callers that already hold the table's
    /// TTL configuration, so reconciling does not re-read the catalog. The
    /// worker calls this once per processed row; the caller is responsible for
    /// the config being current, which the sweep already guarantees by
    /// re-checking it between rows.
    pub(crate) async fn reconcile_ttl_item_with_config(
        &self,
        key_info: &extenddb_core::types::TableKeyInfo,
        item: &Item,
        config: &crate::data::ttl::TtlConfig,
    ) -> Result<(), StorageError> {
        let Some(entry) = crate::data::ttl::entry_for_item(key_info, item, &config.attribute)?
        else {
            return Ok(());
        };
        crate::data::ttl::insert_ttl_entry(
            self,
            &self.account_keyspace(&key_info.account_id),
            &key_info.table_id,
            config.generation,
            &entry,
        )
        .await
        .map(|_| ())
    }

    /// [`Self::reconcile_ttl_transition`] resolved from a table id, for the
    /// transaction recovery path, whose ledger records table ids rather than
    /// names. Images arrive as the ledger's JSON strings; `None` old means
    /// insert-only (pre-field ledgers), `None` new means a delete.
    pub(crate) async fn reconcile_ttl_transition_by_table_id(
        &self,
        table_id: &str,
        old_item_data: Option<&str>,
        new_item_data: Option<&str>,
    ) -> Result<(), StorageError> {
        if old_item_data.is_none() && new_item_data.is_none() {
            return Ok(());
        }
        let query = format!(
            "SELECT account_id, table_name FROM {}.tables WHERE table_id = ?",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(table_id),
            "reconcile_ttl_transition_by_table_id",
        )
        .await?;
        let Some(row) = rows.first() else {
            return Ok(());
        };
        let account_id: String = crate::cassandra_util::get_column(
            row,
            "account_id",
            "reconcile_ttl_transition_by_table_id",
        )?;
        let table_name: String = crate::cassandra_util::get_column(
            row,
            "table_name",
            "reconcile_ttl_transition_by_table_id",
        )?;
        let key_info = self.fetch_table_key_info(&account_id, &table_name).await?;
        let parse = |data: Option<&str>| -> Result<Option<Item>, StorageError> {
            data.map(|data| {
                serde_json::from_str(data).map_err(|error| {
                    StorageError::Internal(format!("Parse recovered TTL item: {error}"))
                })
            })
            .transpose()
        };
        let old = parse(old_item_data)?;
        let new = parse(new_item_data)?;
        self.reconcile_ttl_transition(&key_info, old.as_ref(), new.as_ref())
            .await
    }

    /// One audit pass over a single ready table: re-register every item whose
    /// queue entry is missing. Returns `Some(repaired_count)` when the pass
    /// completed, `None` when it stood aside because the table's TTL
    /// configuration moved mid-scan.
    ///
    /// Deliberately LEASELESS. An earlier revision held the table's control
    /// lease for the whole scan, which suspended expiration, lifecycle
    /// changes, and GSI creation for the scan's duration — hours on a large
    /// table, and "the audit is rare" does not bound how long each one lasts.
    /// The lease bought nothing the protocol does not already provide: the
    /// audit only performs idempotent conditional registrations that defer to
    /// claimed work, so it is safe under concurrent sweeps and backfills, and
    /// a lifecycle change mid-scan is caught by the per-page quorum config
    /// check (a straggler insert into a retired generation is inert dead data
    /// in an unswept partition, the same accepted class as a stale-config
    /// writer). Two hosts auditing the same table duplicate idempotent reads;
    /// at the audit cadence that is cheaper than mutual exclusion.
    ///
    /// The healthy-item cost is one quorum read (see
    /// [`crate::data::ttl::ttl_entry_registered`]); the full write path of
    /// `insert_ttl_entry` runs only for items whose registration is actually
    /// missing. Pages are paced so a large table's audit is a slow background
    /// murmur rather than a read burst.
    pub async fn audit_ttl_queue_for_table(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        metrics: &extenddb_core::metrics::MetricsCollector,
    ) -> Result<Option<usize>, StorageError> {
        /// Pause between scan pages: bounds steady-state audit IO pressure.
        const AUDIT_PAGE_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);

        let Some(config) = self
            .ttl_config_for_table_quorum(account_id, table_name)
            .await?
        else {
            return Ok(None);
        };
        if config.attribute != ttl_attribute {
            return Ok(None);
        }
        let key_info = self.fetch_table_key_info(account_id, table_name).await?;
        let account_keyspace = self.account_keyspace(account_id);
        let mut repaired = 0usize;
        let mut start_key = None;
        loop {
            // Per page, at quorum and uncached: a lifecycle change mid-scan
            // ends the pass rather than auditing against a retired generation.
            if self
                .ttl_config_for_table_quorum(account_id, table_name)
                .await?
                != Some(config.clone())
            {
                return Ok(None);
            }
            let (items, next_key) = self
                .scan_impl(&key_info, Some(1_000), start_key.as_ref(), None, None, None)
                .await?;
            for item in items {
                if let Some(entry) =
                    crate::data::ttl::entry_for_item(&key_info, &item, &config.attribute)?
                {
                    // Cheap verification first; the repair path only on a miss.
                    if crate::data::ttl::ttl_entry_registered(
                        self,
                        &account_keyspace,
                        &key_info.table_id,
                        config.generation,
                        &entry,
                    )
                    .await?
                    {
                        continue;
                    }
                    match crate::data::ttl::insert_ttl_entry(
                        self,
                        &account_keyspace,
                        &key_info.table_id,
                        config.generation,
                        &entry,
                    )
                    .await
                    {
                        Ok(true) => {
                            repaired += 1;
                            metrics.record_ttl_audit_repair(account_id, table_name);
                        }
                        Ok(false) => {}
                        // Claimed work owns this key right now; skip rather
                        // than fail the pass. The item has an entry (it is
                        // being expired), so there is nothing to repair.
                        Err(StorageError::Transient(_)) => {}
                        Err(error) => return Err(error),
                    }
                }
            }
            match next_key {
                Some(key) => start_key = Some(key),
                None => break,
            }
            tokio::time::sleep(AUDIT_PAGE_PAUSE).await;
        }
        Ok(Some(repaired))
    }

    /// Read the durable backfill resume point, if any. Public for direct
    /// backend integration tests; production readers are the backfill itself.
    pub async fn ttl_backfill_cursor(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> Result<Option<TtlBackfillCursor>, StorageError> {
        let query = format!(
            "SELECT ttl_backfill_cursor FROM {}.tables \
             WHERE account_id = ? AND table_name = ?",
            self.catalog_keyspace()
        );
        let Some(row) = crate::cassandra_util::query_optional(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id, table_name),
            "ttl_backfill_cursor",
        )
        .await?
        else {
            return Ok(None);
        };
        let raw: Option<String> = row.get_by_name("ttl_backfill_cursor").ok().flatten();
        // An unparseable cursor is treated as absent: the backfill falls back
        // to a full rescan, which is always correct.
        Ok(raw.and_then(|raw| serde_json::from_str(&raw).ok()))
    }

    /// Persist a backfill resume point. Public for direct backend integration
    /// tests; production writers are the backfill itself.
    ///
    /// Returns whether the write applied. An LWT fenced on the generation, not
    /// a plain write: a plain UPDATE is an upsert, and a backfill racing
    /// DeleteTable would resurrect a partial catalog row for the dead table,
    /// blocking a same-name CreateTable. A refused write means the lifecycle
    /// moved under the scan (disable, re-enable, or table deletion) and the
    /// backfill must stop. One Paxos round per 1,000-item page is noise next
    /// to the page's inserts.
    pub async fn write_ttl_backfill_cursor(
        &self,
        account_id: &str,
        table_name: &str,
        generation: uuid::Uuid,
        cursor: &TtlBackfillCursor,
    ) -> Result<bool, StorageError> {
        let raw = serde_json::to_string(cursor)
            .map_err(|error| StorageError::Internal(format!("TTL cursor encode: {error}")))?;
        let query = format!(
            "UPDATE {}.tables SET ttl_backfill_cursor = ? \
             WHERE account_id = ? AND table_name = ? IF ttl_generation = ?",
            self.catalog_keyspace()
        );
        let result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                raw.as_str(),
                account_id,
                table_name,
                cdrs_tokio::types::value::Bytes::new(generation.as_bytes().to_vec())
            ),
        )
        .await
        .map_err(|error| StorageError::Internal(format!("TTL cursor write: {error}")))?;
        metadata_lwt_applied(&result)
    }

    /// Scan the table and register an expiration entry for every item that
    /// carries a valid TTL timestamp, then publish the generation as ready.
    ///
    /// Runs under the caller's control lease. Resumes from the durable
    /// per-page cursor when one exists for this generation, so a failure
    /// costs one replayed page rather than a rescan; entry inserts are
    /// conditional, so replaying is idempotent.
    async fn backfill_ttl_queue(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        config: &crate::data::ttl::TtlConfig,
    ) -> Result<(), StorageError> {
        let key_info = self.fetch_table_key_info(account_id, table_name).await?;
        let account_keyspace = self.account_keyspace(account_id);

        // Resume from the durable cursor when it belongs to this generation.
        // A backfill that died mid-scan (host crash, deploy) picks up at its
        // last completed page instead of rescanning the table from the top;
        // a cursor from a retired generation is ignored. Registrations are
        // idempotent, so a page replayed around the crash point is harmless.
        let mut start_key: Option<extenddb_core::types::Item> = self
            .ttl_backfill_cursor(account_id, table_name)
            .await?
            .and_then(|cursor| {
                (cursor.generation == config.generation.to_string()).then_some(cursor.last_key)
            });
        loop {
            if self.ttl_config_for_table(account_id, table_name).await? != Some(config.clone()) {
                return Ok(());
            }
            let (items, next_key) = self
                .scan_impl(&key_info, Some(1_000), start_key.as_ref(), None, None, None)
                .await?;
            for item in items {
                if let Some(entry) =
                    crate::data::ttl::entry_for_item(&key_info, &item, ttl_attribute)?
                {
                    crate::data::ttl::insert_ttl_entry(
                        self,
                        &account_keyspace,
                        &key_info.table_id,
                        config.generation,
                        &entry,
                    )
                    .await?;
                }
            }
            match next_key {
                Some(key) => {
                    let applied = self
                        .write_ttl_backfill_cursor(
                            account_id,
                            table_name,
                            config.generation,
                            &TtlBackfillCursor {
                                generation: config.generation.to_string(),
                                last_key: key.clone(),
                            },
                        )
                        .await?;
                    if !applied {
                        // The generation moved or the table is gone; this
                        // scan's registrations belong to a retired lifecycle.
                        return Ok(());
                    }
                    start_key = Some(key);
                }
                None => break,
            }
        }

        let query = format!(
            "UPDATE {}.tables SET ttl_index_ready = true, ttl_backfill_cursor = null \
                 WHERE account_id = ? AND table_name = ? \
                 IF ttl_attribute = ? AND ttl_generation = ? AND table_status = 'ACTIVE'",
            self.catalog_keyspace()
        );
        let ready_result = crate::cassandra_util::query_lwt(
            &self.session,
            &query,
            cdrs_tokio::query_values!(
                account_id,
                table_name,
                ttl_attribute,
                cdrs_tokio::types::value::Bytes::new(config.generation.as_bytes().to_vec())
            ),
        )
        .await
        .map_err(|error| StorageError::Internal(format!("Mark TTL queue ready: {error}")))?;
        let _ = metadata_lwt_applied(&ready_result)?;
        Ok(())
    }

    async fn account_ids(&self) -> Result<Vec<String>, StorageError> {
        let query = format!(
            "SELECT account_id FROM {}.accounts",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(),
            "ttl_account_ids",
        )
        .await?;
        rows.iter()
            .map(|row| crate::cassandra_util::get_column(row, "account_id", "ttl_account_ids"))
            .collect()
    }

    async fn ttl_tables_for_account(
        &self,
        account_id: &str,
        require_ready: bool,
    ) -> Result<Vec<(String, String)>, StorageError> {
        let query = format!(
            "SELECT table_name, table_status, ttl_attribute, ttl_index_ready \
             FROM {}.tables WHERE account_id = ?",
            self.catalog_keyspace()
        );
        let rows = crate::cassandra_util::query_rows(
            &self.session,
            &query,
            cdrs_tokio::query_values!(account_id),
            "ttl_tables_for_account",
        )
        .await?;
        let mut tables = Vec::new();
        for row in rows {
            let status: String =
                crate::cassandra_util::get_column(&row, "table_status", "ttl_tables_for_account")?;
            let attribute: Option<String> = row.get_by_name("ttl_attribute").ok().flatten();
            let ready: bool = row
                .get_by_name("ttl_index_ready")
                .ok()
                .flatten()
                .unwrap_or(false);
            if status == "ACTIVE" && (!require_ready || ready) {
                let Some(attribute) = attribute else {
                    continue;
                };
                let table_name: String = crate::cassandra_util::get_column(
                    &row,
                    "table_name",
                    "ttl_tables_for_account",
                )?;
                tables.push((table_name, attribute));
            }
        }
        Ok(tables)
    }
}

impl MetadataEngine for CassandraEngine {
    fn describe_ttl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TimeToLiveDescription, StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        Box::pin(async move {
            let query = format!(
                "SELECT ttl_attribute, ttl_index_ready, ttl_cleanup_generation \
                 FROM {}.tables WHERE account_id = ? AND table_name = ?",
                self.catalog_keyspace()
            );
            let row = crate::cassandra_util::query_optional(
                &self.session,
                &query,
                cdrs_tokio::query_values!(account_id.as_str(), table_name.as_str()),
                "describe_ttl",
            )
            .await?
            .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;
            let attribute: Option<String> = row.get_by_name("ttl_attribute").ok().flatten();
            let index_ready: Option<bool> = row.get_by_name("ttl_index_ready").ok().flatten();
            let cleanup_generation: Option<uuid::Uuid> =
                row.get_by_name("ttl_cleanup_generation").ok().flatten();
            // The catalog already encodes the full lifecycle; this is just the
            // first reader to surface it. `ttl_index_ready` is published by the
            // backfill when the queue covers every pre-existing item, and
            // `ttl_cleanup_generation` is held until the retired generation's
            // queue is fully drained.
            let time_to_live_status = match (&attribute, index_ready, cleanup_generation) {
                (Some(_), Some(true), _) => TimeToLiveStatus::Enabled,
                (Some(_), _, _) => TimeToLiveStatus::Enabling,
                (None, _, Some(_)) => TimeToLiveStatus::Disabling,
                (None, _, None) => TimeToLiveStatus::Disabled,
            };
            Ok(TimeToLiveDescription {
                time_to_live_status,
                attribute_name: attribute,
            })
        })
    }

    fn update_ttl(
        &self,
        account_id: &str,
        table_name: &str,
        attribute_name: &str,
        enabled: bool,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        let attribute_name = attribute_name.to_owned();
        Box::pin(async move {
            let status_query = format!(
                "SELECT table_status, table_id, ttl_generation FROM {}.tables \
                 WHERE account_id = ? AND table_name = ?",
                self.catalog_keyspace()
            );
            let row = crate::cassandra_util::query_optional(
                &self.session,
                &status_query,
                cdrs_tokio::query_values!(account_id.as_str(), table_name.as_str()),
                "update_ttl_status",
            )
            .await?
            .ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;
            let status: String =
                crate::cassandra_util::get_column(&row, "table_status", "update_ttl_status")?;
            let table_id: String =
                crate::cassandra_util::get_column(&row, "table_id", "update_ttl_status")?;
            let previous_generation: Option<uuid::Uuid> =
                row.get_by_name("ttl_generation").ok().flatten();
            // DELETING is admitted beside ACTIVE: the service runs
            // UpdateTimeToLive's ordinary rules during the window and the write
            // lands on the catalog row the delete then removes (measured
            // 2026-10-25). The other non-ACTIVE statuses keep their refusal.
            if status != "ACTIVE" && status != "DELETING" {
                return Err(StorageError::TableNotActive(table_name));
            }
            if enabled {
                let indexes = crate::data::index::fetch_indexes_for_table(
                    &table_id,
                    &self.session,
                    &self.catalog_keyspace(),
                )
                .await?;
                // Live, so a `settings set` made just before this request
                // decides the refusal; no read when no GSI follows the
                // system setting.
                let default_delay = self.system_index_delay(&indexes).await;
                if let Some((index_name, delay)) = indexes.iter().find_map(|index| {
                    let delay = crate::data::index::effective_delay(index, default_delay);
                    (index.index_type == "GSI" && delay != 0)
                        .then_some((index.index_name.as_str(), delay))
                }) {
                    // A refusal of the request, not a fault.
                    return Err(StorageError::Validation(async_gsi_ttl_refusal(
                        &table_name,
                        index_name,
                        delay,
                    )));
                }
            }

            let generation = uuid::Uuid::new_v4();
            let cleanup_generation = previous_generation.unwrap_or(generation);
            // Work that is already claimed is not a reason to refuse the
            // change. Disabling records `ttl_cleanup_generation` and the
            // cleanup pass drains that work before removing the generation, so
            // the caller does not have to observe or retry around it.
            let query = if enabled {
                format!(
                    "UPDATE {}.tables SET ttl_attribute = ?, ttl_generation = ?, \
                     ttl_index_ready = false, ttl_backfill_cursor = null \
                     WHERE account_id = ? AND table_name = ? \
                     IF table_status IN ('ACTIVE', 'DELETING') AND ttl_sweep_owner = null \
                     AND ttl_cleanup_generation = null \
                     AND ttl_attribute = null AND ttl_generation = null",
                    self.catalog_keyspace()
                )
            } else {
                format!(
                    "UPDATE {}.tables SET ttl_attribute = null, ttl_generation = null, \
                     ttl_cleanup_generation = ?, ttl_index_ready = false, \
                     ttl_backfill_cursor = null \
                     WHERE account_id = ? AND table_name = ? \
                     IF table_status IN ('ACTIVE', 'DELETING') AND ttl_sweep_owner = null \
                     AND ttl_cleanup_generation = null \
                     AND ttl_attribute = ? AND ttl_generation = ?",
                    self.catalog_keyspace()
                )
            };
            let values = if enabled {
                cdrs_tokio::query_values!(
                    attribute_name.as_str(),
                    cdrs_tokio::types::value::Bytes::new(generation.as_bytes().to_vec()),
                    account_id.as_str(),
                    table_name.as_str()
                )
            } else {
                cdrs_tokio::query_values!(
                    cdrs_tokio::types::value::Bytes::new(cleanup_generation.as_bytes().to_vec()),
                    account_id.as_str(),
                    table_name.as_str(),
                    attribute_name.as_str(),
                    cdrs_tokio::types::value::Bytes::new(cleanup_generation.as_bytes().to_vec())
                )
            };

            // A sweep holds `ttl_sweep_owner` for the duration of one batch, and
            // a sweep starts every scan interval for every TTL-enabled table, so
            // colliding with one is routine. Retry briefly rather than making
            // the caller absorb a lease collision as a table-state error.
            let mut applied = false;
            let mut sweep_in_progress = false;
            for attempt in 0..=TTL_CONTROL_MAX_RETRIES {
                let result =
                    crate::cassandra_util::query_lwt(&self.session, &query, values.clone()).await?;
                let row = result
                    .response_body()
                    .ok()
                    .and_then(cdrs_tokio::frame::message_response::ResponseBody::into_rows)
                    .and_then(|rows| rows.into_iter().next());
                let Some(row) = row else { break };
                applied = row.get_r_by_name("[applied]").unwrap_or(false);
                if applied {
                    break;
                }
                let sweep_owner: Option<uuid::Uuid> =
                    row.get_by_name("ttl_sweep_owner").ok().flatten();
                sweep_in_progress = sweep_owner.is_some();
                if !sweep_in_progress || attempt == TTL_CONTROL_MAX_RETRIES {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(
                    TTL_CONTROL_RETRY_DELAY_MS * u64::from(attempt + 1),
                ))
                .await;
            }
            if !applied {
                if sweep_in_progress {
                    return Err(StorageError::IndexesInUse(format!(
                        "Time to live for table {table_name} cannot be changed while an \
                         expiration sweep is in progress. Retry the request."
                    )));
                }
                let row = crate::cassandra_util::query_optional(
                    &self.session,
                    &status_query,
                    cdrs_tokio::query_values!(account_id.as_str(), table_name.as_str()),
                    "update_ttl_recheck",
                )
                .await?;
                // An ACTIVE or DELETING table that refused the write has a TTL
                // state the request was not checked against: the engine checks
                // it again.
                return match row {
                    None => Err(StorageError::TableNotFound(table_name)),
                    Some(row) => {
                        let status: String = crate::cassandra_util::get_column(
                            &row,
                            "table_status",
                            "update_ttl_recheck",
                        )?;
                        Err(refused_ttl_write_error(&status, table_name))
                    }
                };
            }
            // The lifecycle change is durable; the issuing host must not keep
            // serving the old configuration from its cache.
            self.invalidate_ttl_config_cache(&account_id, &table_name);
            // Disable does NOT drain the retired generation's queue here: the
            // drain visits every leftover entry and used to make the API call
            // take as long as the queue was deep. `ttl_cleanup_generation`
            // stays set (the table reports DISABLING) until the worker's
            // pending-cleanup pass finishes the drain and clears it.
            Ok(())
        })
    }

    fn tag_resource(&self, arn: &str, tags: &[Tag]) -> BoxFuture<'_, Result<(), StorageError>> {
        let arn = arn.to_owned();
        let tags = tags.to_vec();
        let catalog = self.catalog_keyspace();
        Box::pin(async move {
            for tag in &tags {
                let query = format!(
                    "INSERT INTO {catalog}.tags (resource_arn, tag_key, tag_value) VALUES (?, ?, ?)"
                );
                self.session_arc()
                    .run(
                        Stmt::Write,
                        &query,
                        cdrs_tokio::query_values!(
                            arn.as_str(),
                            tag.key.as_str(),
                            tag.value.as_str()
                        ),
                    )
                    .await
                    .map_err(|error| {
                        tracing::error!("tag_resource: {error}");
                        StorageError::Internal("Database error".to_owned())
                    })?;
            }
            Ok(())
        })
    }

    fn untag_resource(
        &self,
        arn: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let arn = arn.to_owned();
        let tag_keys = tag_keys.to_vec();
        let catalog = self.catalog_keyspace();
        Box::pin(async move {
            for key in &tag_keys {
                let query =
                    format!("DELETE FROM {catalog}.tags WHERE resource_arn = ? AND tag_key = ?");
                self.session_arc()
                    .run(
                        Stmt::Write,
                        &query,
                        cdrs_tokio::query_values!(arn.as_str(), key.as_str()),
                    )
                    .await
                    .map_err(|error| {
                        tracing::error!("untag_resource: {error}");
                        StorageError::Internal("Database error".to_owned())
                    })?;
            }
            Ok(())
        })
    }

    fn list_tags(&self, arn: &str) -> BoxFuture<'_, Result<Vec<Tag>, StorageError>> {
        let arn = arn.to_owned();
        let catalog = self.catalog_keyspace();
        Box::pin(async move {
            let query =
                format!("SELECT tag_key, tag_value FROM {catalog}.tags WHERE resource_arn = ?");
            let result = self
                .session_arc()
                .run(Stmt::Read, &query, cdrs_tokio::query_values!(arn.as_str()))
                .await
                .map_err(|e| {
                    tracing::error!("list_tags: {e}");
                    StorageError::Internal("Database error".to_owned())
                })?;

            let rows = result
                .response_body()
                .map_err(|e| StorageError::Internal(e.to_string()))?
                .into_rows()
                .unwrap_or_default();

            let mut tags = Vec::with_capacity(rows.len());
            for row in rows {
                let key: String = crate::cassandra_util::get_column(&row, "tag_key", "list_tags")?;
                let value: String =
                    crate::cassandra_util::get_column(&row, "tag_value", "list_tags")?;
                tags.push(Tag { key, value });
            }
            Ok(tags)
        })
    }

    fn tables_with_ttl(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        let account_id = account_id.to_owned();
        Box::pin(async move { self.ttl_tables_for_account(&account_id, false).await })
    }

    fn all_tables_with_ttl(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, String, String)>, StorageError>> {
        Box::pin(async move {
            let mut result = Vec::new();
            for account_id in self.account_ids().await? {
                for (table_name, attribute) in
                    self.ttl_tables_for_account(&account_id, false).await?
                {
                    result.push((account_id.clone(), table_name, attribute));
                }
            }
            Ok(result)
        })
    }

    fn all_tables_with_ttl_index_ready(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, String, String)>, StorageError>> {
        Box::pin(async move {
            let mut result = Vec::new();
            for account_id in self.account_ids().await? {
                for (table_name, attribute) in
                    self.ttl_tables_for_account(&account_id, true).await?
                {
                    result.push((account_id.clone(), table_name, attribute));
                }
            }
            Ok(result)
        })
    }

    fn create_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        let ttl_attribute = ttl_attribute.to_owned();
        Box::pin(async move {
            let Some(config) = self.ttl_config_for_table(&account_id, &table_name).await? else {
                return Ok(());
            };
            if config.attribute != ttl_attribute {
                return Ok(());
            }
            // The backfill is a full table scan. Take the table's control lease
            // so one host scans it at a time: the enable request and every
            // host's retry pass all land here, and without the lease they would
            // each rescan the whole table. Returning early is safe — whoever
            // holds the lease publishes `ttl_index_ready`.
            let Some(owner) = self
                .acquire_ttl_control_lease(&account_id, &table_name)
                .await?
            else {
                return Ok(());
            };
            let result = self
                .backfill_ttl_queue(&account_id, &table_name, &ttl_attribute, &config)
                .await;
            let _ = self
                .release_ttl_sweep_lease(&account_id, &table_name, owner)
                .await;
            result
        })
    }

    fn drop_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        _ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        Box::pin(async move {
            let ready_query = format!(
                "UPDATE {}.tables SET ttl_index_ready = false \
                 WHERE account_id = ? AND table_name = ? IF ttl_attribute = null",
                self.catalog_keyspace()
            );
            let ready_result = crate::cassandra_util::query_lwt(
                &self.session,
                &ready_query,
                cdrs_tokio::query_values!(account_id.as_str(), table_name.as_str()),
            )
            .await
            .map_err(|error| StorageError::Internal(format!("Disable TTL queue: {error}")))?;
            let _ = metadata_lwt_applied(&ready_result)?;
            Ok(())
        })
    }

    fn find_expired_items_indexed(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<Item>, StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        let ttl_attribute = ttl_attribute.to_owned();
        Box::pin(async move {
            if limit == 0 {
                return Ok(Vec::new());
            }
            let Some(config) = self.ttl_config_for_table(&account_id, &table_name).await? else {
                return Ok(Vec::new());
            };
            if config.attribute != ttl_attribute {
                return Ok(Vec::new());
            }
            let key_info = self.fetch_table_key_info(&account_id, &table_name).await?;
            let account_keyspace = self.account_keyspace(&account_id);
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs() as i64;
            let current_bucket = now / crate::data::ttl::TTL_BUCKET_SECONDS;
            let bucket_query = format!(
                "SELECT bucket, shard FROM {account_keyspace}.ttl_expiration_buckets \
                 WHERE table_id = ? AND generation = ? AND bucket <= ?"
            );
            let bucket_rows = crate::cassandra_util::query_rows(
                &self.session,
                &bucket_query,
                cdrs_tokio::query_values!(
                    key_info.table_id.as_str(),
                    cdrs_tokio::types::value::Bytes::new(config.generation.as_bytes().to_vec()),
                    current_bucket
                ),
                "find_expired_buckets",
            )
            .await?;
            let mut partitions: Vec<(i64, i32)> = Vec::with_capacity(bucket_rows.len());
            for row in bucket_rows {
                partitions.push((
                    crate::cassandra_util::get_column(&row, "bucket", "find_expired_buckets")?,
                    crate::cassandra_util::get_column(&row, "shard", "find_expired_buckets")?,
                ));
            }
            if !partitions.is_empty() {
                let rotation = ((now / 60) as usize) % partitions.len();
                partitions.rotate_left(rotation);
            }

            let mut expired = Vec::with_capacity(limit);
            for (index, (bucket, shard)) in partitions.iter().enumerate() {
                let remaining = limit - expired.len();
                if remaining == 0 {
                    break;
                }
                let partitions_left = partitions.len() - index;
                let partition_limit = remaining.div_ceil(partitions_left).max(1);
                let query = format!(
                    "SELECT expires_at, key_hash, key_data \
                     FROM {account_keyspace}.ttl_expirations \
                     WHERE table_id = ? AND generation = ? AND bucket = ? AND shard = ? \
                     AND expires_at <= ? LIMIT {partition_limit}"
                );
                let rows = crate::cassandra_util::query_rows(
                    &self.session,
                    &query,
                    cdrs_tokio::query_values!(
                        key_info.table_id.as_str(),
                        cdrs_tokio::types::value::Bytes::new(config.generation.as_bytes().to_vec()),
                        *bucket,
                        *shard,
                        now
                    ),
                    "find_expired_items",
                )
                .await?;
                for row in rows {
                    let entry = crate::data::ttl::TtlEntry {
                        bucket: *bucket,
                        expires_at: crate::cassandra_util::get_column(
                            &row,
                            "expires_at",
                            "find_expired_items",
                        )?,
                        shard: *shard,
                        key_hash: crate::cassandra_util::get_column(
                            &row,
                            "key_hash",
                            "find_expired_items",
                        )?,
                        key_data: crate::cassandra_util::get_column(
                            &row,
                            "key_data",
                            "find_expired_items",
                        )?,
                    };
                    let key: Item = serde_json::from_str(&entry.key_data).map_err(|error| {
                        StorageError::Internal(format!("Parse TTL key: {error}"))
                    })?;
                    let current = self.get_item_quorum(&key_info, &key).await?;
                    if let Some(item) = current.as_ref().filter(|item| {
                        crate::data::ttl::ttl_epoch_seconds(item, &ttl_attribute)
                            == Some(entry.expires_at)
                    }) {
                        expired.push(item.clone());
                    } else if crate::data::ttl::retire_pending_ttl_work(
                        self,
                        &account_keyspace,
                        &key_info,
                        config.generation,
                        &entry,
                    )
                    .await?
                        && let Some(item) = current
                    {
                        self.reconcile_ttl_item_with_config(&key_info, &item, &config)
                            .await?;
                    }
                }
            }
            Ok(expired)
        })
    }

    fn refresh_table_size(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_owned();
        let table_name = table_name.to_owned();
        Box::pin(async move {
            let key_info = self.fetch_table_key_info(&account_id, &table_name).await?;
            let mut count = 0_i64;
            let mut size = 0_i64;
            let mut start_key = None;
            loop {
                let (items, next_key) = self
                    .scan_impl(&key_info, Some(1_000), start_key.as_ref(), None, None, None)
                    .await?;
                for item in items {
                    count += 1;
                    size = size.saturating_add(
                        serde_json::to_vec(&item)
                            .map_err(|error| StorageError::Internal(error.to_string()))?
                            .len() as i64,
                    );
                }
                match next_key {
                    Some(key) => start_key = Some(key),
                    None => break,
                }
            }
            let query = format!(
                "UPDATE {}.tables SET item_count = ?, table_size_bytes = ? \
                 WHERE account_id = ? AND table_name = ? IF EXISTS",
                self.catalog_keyspace()
            );
            crate::cassandra_util::query_lwt(
                &self.session,
                &query,
                cdrs_tokio::query_values!(count, size, account_id.as_str(), table_name.as_str()),
            )
            .await
            .map_err(|error| StorageError::Internal(format!("Refresh table size: {error}")))?;
            Ok(())
        })
    }

    fn list_active_table_names(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<String>, StorageError>> {
        let account_id = account_id.to_owned();
        Box::pin(async move {
            let query = format!(
                "SELECT table_name, table_status FROM {}.tables WHERE account_id = ?",
                self.catalog_keyspace()
            );
            let rows = crate::cassandra_util::query_rows(
                &self.session,
                &query,
                cdrs_tokio::query_values!(account_id.as_str()),
                "list_active_table_names",
            )
            .await?;
            let mut tables = Vec::new();
            for row in rows {
                let status: String = crate::cassandra_util::get_column(
                    &row,
                    "table_status",
                    "list_active_table_names",
                )?;
                if status == "ACTIVE" {
                    tables.push(crate::cassandra_util::get_column(
                        &row,
                        "table_name",
                        "list_active_table_names",
                    )?);
                }
            }
            Ok(tables)
        })
    }

    fn all_active_tables(&self) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        Box::pin(async move {
            let mut result = Vec::new();
            for account_id in self.account_ids().await? {
                for table_name in self.list_active_table_names(&account_id).await? {
                    result.push((account_id.clone(), table_name));
                }
            }
            Ok(result)
        })
    }
}

fn metadata_lwt_applied(result: &cdrs_tokio::frame::Envelope) -> Result<bool, StorageError> {
    let rows = result
        .response_body()
        .map_err(|error| StorageError::Internal(format!("Parse TTL metadata LWT: {error}")))?
        .into_rows()
        .unwrap_or_default();
    let Some(row) = rows.first() else {
        return Err(StorageError::Internal(
            "TTL metadata LWT returned no result".to_owned(),
        ));
    };
    row.get_r_by_name("[applied]")
        .map_err(|error| StorageError::Internal(format!("Parse TTL metadata result: {error}")))
}

/// The refusal of a TTL enable on a table with an asynchronously propagated
/// GSI: the expiration queue cannot keep such an index consistent (ADR-0010).
/// Names the first such index and its effective delay; with the default
/// `index_propagation_delay_ms` (10 ms) every GSI that sets no delay of its
/// own is asynchronous.
fn async_gsi_ttl_refusal(table_name: &str, index_name: &str, delay_ms: u64) -> String {
    format!(
        "Time to Live cannot be enabled on table {table_name}: the Cassandra backend does not \
         support TTL on a table with an asynchronously propagated global secondary index, and \
         index {index_name} propagates after {delay_ms} ms (an index that sets no delay of its \
         own uses the index_propagation_delay_ms setting)"
    )
}

/// The error for a TTL write the conditional update refused, from the table
/// status read afterwards. ACTIVE and DELETING mean the TTL state changed, so
/// the engine reads it again (`ConditionFailed`), as on SQLite, PostgreSQL and
/// MongoDB; any other status is `TableNotActive`.
fn refused_ttl_write_error(status: &str, table_name: String) -> StorageError {
    if status == "ACTIVE" || status == "DELETING" {
        StorageError::ConditionFailed(None)
    } else {
        StorageError::TableNotActive(table_name)
    }
}

#[cfg(test)]
mod tests {
    use extenddb_storage::error::StorageError;

    #[test]
    fn a_refused_ttl_write_is_a_lost_race_on_an_active_or_deleting_table() {
        for status in ["ACTIVE", "DELETING"] {
            let e = super::refused_ttl_write_error(status, "T".to_owned());
            assert!(
                matches!(e, StorageError::ConditionFailed(_)),
                "{status}: {e:?}"
            );
        }
        for status in ["CREATING", "UPDATING"] {
            let e = super::refused_ttl_write_error(status, "T".to_owned());
            assert!(
                matches!(e, StorageError::TableNotActive(_)),
                "{status}: {e:?}"
            );
        }
    }

    #[test]
    fn the_async_gsi_ttl_refusal_names_the_table_index_and_delay() {
        let msg = super::async_gsi_ttl_refusal("Music", "by_artist", 10);
        assert_eq!(
            msg,
            "Time to Live cannot be enabled on table Music: the Cassandra backend does not \
             support TTL on a table with an asynchronously propagated global secondary index, \
             and index by_artist propagates after 10 ms (an index that sets no delay of its own \
             uses the index_propagation_delay_ms setting)"
        );
    }
}
