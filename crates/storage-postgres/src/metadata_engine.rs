// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `MetadataEngine` trait implementation for `PostgresEngine`.

use extenddb_core::types::{Item, Tag, TimeToLiveDescription, TimeToLiveStatus};
use extenddb_storage::MetadataEngine;
use extenddb_storage::error::StorageError;
use futures::future::BoxFuture;

use crate::PostgresEngine;
use crate::data;
use crate::delete_table::SYNC_DROP_LOCK_TIMEOUT;

/// A table's TTL description from its catalog columns, as DescribeTimeToLive
/// reports it. Shared with CreateBackup, which records it for DescribeBackup.
pub(crate) fn ttl_description(
    ttl_attr: Option<String>,
    index_ready: Option<bool>,
) -> TimeToLiveDescription {
    match ttl_attr {
        Some(attr) => TimeToLiveDescription {
            // Enabled only once the queue backfill has published
            // readiness; until then pre-existing items are still
            // being registered. Postgres disable tears the queue
            // down synchronously, so it has no Disabling state.
            time_to_live_status: if index_ready == Some(true) {
                TimeToLiveStatus::Enabled
            } else {
                TimeToLiveStatus::Enabling
            },
            attribute_name: Some(attr),
        },
        None => TimeToLiveDescription {
            time_to_live_status: TimeToLiveStatus::Disabled,
            attribute_name: None,
        },
    }
}

/// The pause between attempts to drop a table's TTL index, in which requests
/// queued behind a timed-out attempt get their locks. Each attempt waits at
/// most `SYNC_DROP_LOCK_TIMEOUT` (1 s), the bound `DeleteTable` puts on the
/// stall a queued `ACCESS EXCLUSIVE` request can cause.
const TTL_DROP_RETRY_PAUSE: std::time::Duration = std::time::Duration::from_millis(250);
/// How long one bounded TTL index drop keeps retrying a lock wait before it
/// gives up. A disable that gives up still answers 200, and the index stays:
/// every write still evaluates its `::BIGINT` cast of the old attribute. The
/// TTL worker's pass (`drop_leftover_ttl_indexes`) retries the drop, and a
/// re-enable on another attribute replaces it (`create_ttl_index`).
const TTL_DROP_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// One attempt at `sql`, a `DROP INDEX`, with the lock wait bounded.
async fn ttl_drop_attempt(conn: &mut sqlx::PgConnection, sql: &str) -> Result<(), sqlx::Error> {
    data::set_lock_timeout(conn, SYNC_DROP_LOCK_TIMEOUT).await?;
    sqlx::query(sqlx::AssertSqlSafe(sql.to_owned()))
        .execute(&mut *conn)
        .await?;
    Ok(())
}

impl PostgresEngine {
    /// Drop the TTL index `index_name` from the data database, while the
    /// caller holds the table's catalog row `FOR UPDATE` in `row`.
    ///
    /// The drop needs ACCESS EXCLUSIVE, and while it waits, every later lock
    /// request on the table queues behind it. So each attempt waits at most
    /// `SYNC_DROP_LOCK_TIMEOUT`, which bounds the stall a long reader can
    /// cause, and the drop retries until `TTL_DROP_BUDGET`. The index name
    /// carries no attribute, so an enable must not replace the index between
    /// two attempts; holding the row makes its catalog update wait for the
    /// drop. Every path locks the catalog row before the data table.
    ///
    /// On one shared database each attempt runs in a savepoint of `row`, so
    /// a disable holds one pooled connection, not two; with a separate data
    /// database each attempt is its own data transaction.
    async fn drop_ttl_index_bounded(
        &self,
        row: &mut sqlx::PgConnection,
        index_name: &str,
    ) -> Result<(), sqlx::Error> {
        let sql = format!("DROP INDEX IF EXISTS \"{index_name}\"");
        let deadline = std::time::Instant::now() + TTL_DROP_BUDGET;
        loop {
            let dropped = if self.shared_data_pool {
                sqlx::query("SAVEPOINT ttl_index_drop")
                    .execute(&mut *row)
                    .await?;
                let dropped = ttl_drop_attempt(&mut *row, &sql).await;
                let end = if dropped.is_ok() {
                    "RELEASE SAVEPOINT ttl_index_drop"
                } else {
                    "ROLLBACK TO SAVEPOINT ttl_index_drop"
                };
                sqlx::query(end).execute(&mut *row).await?;
                dropped
            } else {
                let mut tx = self.data_pool.begin().await?;
                match ttl_drop_attempt(&mut tx, &sql).await {
                    Ok(()) => tx.commit().await,
                    Err(e) => Err(e),
                }
            };
            match dropped {
                Ok(()) => return Ok(()),
                Err(e) if data::lock_wait_failed(&e) && std::time::Instant::now() < deadline => {
                    // The timed-out attempt is rolled back; pause so the
                    // requests queued behind it run before the next one.
                    tokio::time::sleep(TTL_DROP_RETRY_PAUSE).await;
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// The TTL worker's retry of drops a disable gave up on: drop the TTL
    /// index of every table whose TTL is disabled. Returns how many it
    /// dropped; a drop that gives up again is left to the next pass. One
    /// `pg_class` query on the data database finds the TTL indexes, normally
    /// only those of tables with TTL enabled, and one catalog query keeps the
    /// disabled ones. Each drop holds the table's
    /// catalog row `FOR UPDATE` and rechecks that TTL is still off, so an
    /// enable racing it waits and builds its own index after the drop; a row
    /// another request holds is skipped until the next pass.
    pub(crate) async fn drop_leftover_ttl_indexes(&self) -> Result<usize, StorageError> {
        let prefix = format!("idx_ttl_{}", data::STORAGE_RELATION_PREFIX);
        let names: Vec<String> = sqlx::query_scalar(
            "SELECT relname::text FROM pg_class WHERE relkind = 'i' AND starts_with(relname::text, $1)",
        )
        .bind(&prefix)
        .fetch_all(&self.data_pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        if names.is_empty() {
            return Ok(0);
        }
        let ids: Vec<String> = names
            .iter()
            .filter_map(|n| n.strip_prefix(prefix.as_str()).map(str::to_owned))
            .collect();
        let disabled: Vec<String> = sqlx::query_scalar(
            "SELECT table_id FROM tables WHERE table_id = ANY($1) AND ttl_attribute IS NULL",
        )
        .bind(&ids)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut dropped = 0;
        for table_id in disabled {
            let mut row = self
                .pool
                .begin()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            let still_off: Option<i32> = sqlx::query_scalar(
                "SELECT 1 FROM tables WHERE table_id = $1 AND ttl_attribute IS NULL \
                 FOR UPDATE SKIP LOCKED",
            )
            .bind(&table_id)
            .fetch_optional(&mut *row)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            if still_off.is_none() {
                continue;
            }
            match self
                .drop_ttl_index_bounded(&mut row, &format!("{prefix}{table_id}"))
                .await
            {
                Ok(()) => {}
                // A reader still holds the table; the next pass retries.
                Err(e) if data::lock_wait_failed(&e) => {
                    tracing::debug!("TTL worker: leftover TTL index drop for {table_id}: {e}");
                    continue;
                }
                Err(e) => {
                    tracing::warn!("TTL worker: leftover TTL index drop for {table_id}: {e}");
                    continue;
                }
            }
            row.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            dropped += 1;
        }
        Ok(dropped)
    }

    /// [`Self::drop_leftover_ttl_indexes`], the TTL worker's pass, for tests.
    #[cfg(feature = "test-hooks")]
    #[doc(hidden)]
    pub async fn drop_leftover_ttl_indexes_for_tests(&self) -> Result<usize, StorageError> {
        self.drop_leftover_ttl_indexes().await
    }
}

impl MetadataEngine for PostgresEngine {
    fn describe_ttl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TimeToLiveDescription, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move {
            let row: Option<(Option<String>, Option<bool>)> = sqlx::query_as(
                "SELECT ttl_attribute, ttl_index_ready FROM tables \
                 WHERE account_id = $1 AND table_name = $2",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let (ttl_attr, index_ready) =
                row.ok_or_else(|| StorageError::TableNotFound(table_name.clone()))?;

            Ok(ttl_description(ttl_attr, index_ready))
        })
    }

    fn update_ttl(
        &self,
        account_id: &str,
        table_name: &str,
        attribute_name: &str,
        enabled: bool,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let attribute_name = attribute_name.to_string();
        Box::pin(async move {
            let ttl_val: Option<&str> = if enabled { Some(&attribute_name) } else { None };
            let index_ready = false;
            // A disable applies only while TTL is on for the attribute the
            // engine read. An enable has no condition. Two enables that both
            // pass the first read both succeed, and the last write is in
            // force. DynamoDB let both succeed in 7 of 13 measured rounds.
            let expected: Option<&str> = if enabled { None } else { Some(&attribute_name) };

            // DELETING is admitted beside ACTIVE: the service runs
            // UpdateTimeToLive's ordinary rules during the window and the write
            // lands on the catalog row the delete then removes (measured
            // 2026-10-25). The other non-ACTIVE statuses keep their refusal.
            let result = sqlx::query(
                "UPDATE tables SET ttl_attribute = $1, ttl_index_ready = $4 \
                 WHERE account_id = $2 AND table_name = $3 \
                 AND table_status IN ('ACTIVE', 'DELETING') \
                 AND ($5::bool OR ttl_attribute IS NOT DISTINCT FROM $6::text)",
            )
            .bind(ttl_val)
            .bind(&account_id)
            .bind(&table_name)
            .bind(index_ready)
            .bind(enabled)
            .bind(expected)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            if result.rows_affected() == 0 {
                let exists: Option<(String,)> = sqlx::query_as(
                    "SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2",
                )
                .bind(&account_id)
                .bind(&table_name)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

                return match exists {
                    None => Err(StorageError::TableNotFound(table_name)),
                    Some((status,)) if status == "ACTIVE" || status == "DELETING" => {
                        Err(StorageError::ConditionFailed(None))
                    }
                    Some(_) => Err(StorageError::TableNotActive(table_name)),
                };
            }

            Ok(())
        })
    }

    fn tag_resource(&self, arn: &str, tags: &[Tag]) -> BoxFuture<'_, Result<(), StorageError>> {
        let arn = arn.to_string();
        let tags = tags.to_vec();
        Box::pin(async move {
            for tag in &tags {
                sqlx::query(
                    "INSERT INTO tags (resource_arn, tag_key, tag_value) VALUES ($1, $2, $3) \
                     ON CONFLICT (resource_arn, tag_key) DO UPDATE SET tag_value = EXCLUDED.tag_value",
                )
                .bind(&arn)
                .bind(&tag.key)
                .bind(&tag.value)
                .execute(&self.pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Ok(())
        })
    }

    fn untag_resource(
        &self,
        arn: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let arn = arn.to_string();
        let tag_keys = tag_keys.to_vec();
        Box::pin(async move {
            for key in &tag_keys {
                sqlx::query("DELETE FROM tags WHERE resource_arn = $1 AND tag_key = $2")
                    .bind(&arn)
                    .bind(key)
                    .execute(&self.pool)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            Ok(())
        })
    }

    fn list_tags(&self, arn: &str) -> BoxFuture<'_, Result<Vec<Tag>, StorageError>> {
        let arn = arn.to_string();
        Box::pin(async move {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT tag_key, tag_value FROM tags WHERE resource_arn = $1 ORDER BY tag_key",
            )
            .bind(&arn)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows
                .into_iter()
                .map(|(key, value)| Tag { key, value })
                .collect())
        })
    }

    fn tables_with_ttl(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT table_name, ttl_attribute FROM tables \
                 WHERE account_id = $1 AND ttl_attribute IS NOT NULL AND table_status = 'ACTIVE'",
            )
            .bind(&account_id)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows)
        })
    }

    fn refresh_table_size(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let (table_id,): (String,) = sqlx::query_as(
                "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let data_table = data::data_table_name(&table_id);

            let count_sql = format!("SELECT COUNT(*) FROM {data_table}");
            let (item_count,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(count_sql))
                .fetch_one(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            let size_sql = format!("SELECT COALESCE(pg_total_relation_size('{data_table}'), 0)");
            let (table_size,): (i64,) = sqlx::query_as(sqlx::AssertSqlSafe(size_sql))
                .fetch_one(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            sqlx::query(
                "UPDATE tables SET item_count = $1, table_size_bytes = $2 \
                 WHERE account_id = $3 AND table_name = $4 AND table_status = 'ACTIVE'",
            )
            .bind(item_count)
            .bind(table_size)
            .bind(&account_id)
            .bind(&table_name)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(())
        })
    }

    fn list_active_table_names(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<String>, StorageError>> {
        let account_id = account_id.to_string();
        Box::pin(async move {
            let rows: Vec<(String,)> = sqlx::query_as(
                "SELECT table_name FROM tables WHERE account_id = $1 AND table_status = 'ACTIVE' ORDER BY table_name",
            )
            .bind(&account_id)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows.into_iter().map(|(n,)| n).collect())
        })
    }

    fn all_tables_with_ttl(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, String, String)>, StorageError>> {
        Box::pin(async move {
            let rows: Vec<(String, String, String)> = sqlx::query_as(
                "SELECT account_id, table_name, ttl_attribute FROM tables \
                 WHERE ttl_attribute IS NOT NULL AND table_status = 'ACTIVE'",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows)
        })
    }

    fn all_tables_with_ttl_index_ready(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, String, String)>, StorageError>> {
        Box::pin(async move {
            let rows: Vec<(String, String, String)> = sqlx::query_as(
                "SELECT account_id, table_name, ttl_attribute FROM tables \
                 WHERE ttl_attribute IS NOT NULL AND ttl_index_ready = TRUE AND table_status = 'ACTIVE'",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows)
        })
    }

    fn create_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let ttl_attribute = ttl_attribute.to_string();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let (table_id, current_attr): (String, Option<String>) = sqlx::query_as(
                "SELECT table_id, ttl_attribute FROM tables \
                 WHERE account_id = $1 AND table_name = $2",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            // Strip quotes for index name (data_table_name returns quoted identifier).
            let data_table = data::data_table_name(&table_id);
            let bare_table = data_table.trim_matches('"');
            let index_name = format!("idx_ttl_{bare_table}");

            // IF NOT EXISTS below keeps any index of this name, so drop one
            // that would be wrong to publish readiness over: an INVALID
            // leftover of a CONCURRENTLY build that failed partway (it indexes
            // nothing), or a valid one on another attribute, left by a disable
            // whose bounded drop gave up. The name carries no attribute, so
            // the definition is checked; the attribute allowlist
            // (`validate_ttl_attribute_name`) admits no quote, so the literal
            // is rendered as written. A stale task whose attribute is no
            // longer the table's must not drop the current lifecycle's index;
            // its readiness update below is fenced out anyway.
            let existing: Option<(bool, String)> = sqlx::query_as(
                "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i \
                 JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname = $1",
            )
            .bind(&index_name)
            .fetch_optional(&self.data_pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            let indexed = format!("(item_data -> '{ttl_attribute}'::text)");
            if let Some((valid, def)) = existing
                && (!valid || !def.contains(&indexed))
                && current_attr.as_deref() == Some(ttl_attribute.as_str())
            {
                // Under the row, as a disable's drop is, and only while the
                // attribute is still this one. On failure readiness stays off
                // and the caller's deferral (or the TTL worker's next pass)
                // retries the build.
                let mut row = self
                    .pool
                    .begin()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let current: Option<i32> = sqlx::query_scalar(
                    "SELECT 1 FROM tables WHERE table_id = $1 AND ttl_attribute = $2 FOR UPDATE",
                )
                .bind(&table_id)
                .bind(&ttl_attribute)
                .fetch_optional(&mut *row)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
                if current.is_some() {
                    self.drop_ttl_index_bounded(&mut row, &index_name)
                        .await
                        .map_err(|e| {
                            StorageError::Internal(format!("TTL index drop failed: {e}"))
                        })?;
                }
                row.commit()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            }

            let sql = format!(
                "CREATE INDEX CONCURRENTLY IF NOT EXISTS \"{index_name}\" \
                 ON {data_table} (((item_data->'{ttl_attribute}'->>'N')::BIGINT)) \
                 WHERE (item_data->'{ttl_attribute}'->>'N') IS NOT NULL"
            );
            sqlx::query(sqlx::AssertSqlSafe(sql))
                .execute(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(format!("TTL index creation failed: {e}")))?;

            // Fenced on the attribute this build actually indexed: a stale
            // task surviving a disable / re-enable-with-different-attribute
            // must not certify the new lifecycle's readiness.
            sqlx::query(
                "UPDATE tables SET ttl_index_ready = TRUE \
                 WHERE account_id = $1 AND table_name = $2 AND ttl_attribute = $3",
            )
            .bind(&account_id)
            .bind(&table_name)
            .bind(&ttl_attribute)
            .execute(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(())
        })
    }

    fn drop_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        _ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let internal = |e: sqlx::Error| StorageError::Internal(e.to_string());
            // The row stays locked across the drop's attempts, so an enable
            // waits for the drop instead of building its index between two
            // attempts, where a later one would drop it.
            let mut row = self.pool.begin().await.map_err(internal)?;
            let (table_id, ttl_attribute): (String, Option<String>) = sqlx::query_as(
                "SELECT table_id, ttl_attribute FROM tables \
                 WHERE account_id = $1 AND table_name = $2 FOR UPDATE",
            )
            .bind(&account_id)
            .bind(&table_name)
            .fetch_one(&mut *row)
            .await
            .map_err(internal)?;
            if ttl_attribute.is_some() {
                // An enable committed after this disable. The index is the
                // enable's to keep or replace (`create_ttl_index` checks its
                // definition), not this drop's.
                return Ok(());
            }

            let data_table = data::data_table_name(&table_id);
            let bare_table = data_table.trim_matches('"');
            let index_name = format!("idx_ttl_{bare_table}");

            sqlx::query("UPDATE tables SET ttl_index_ready = FALSE WHERE table_id = $1")
                .bind(&table_id)
                .execute(&mut *row)
                .await
                .map_err(internal)?;

            self.drop_ttl_index_bounded(&mut row, &index_name)
                .await
                .map_err(|e| StorageError::Internal(format!("TTL index drop failed: {e}")))?;
            row.commit().await.map_err(internal)
        })
    }

    fn find_expired_items_indexed(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<Item>, StorageError>> {
        let account_id = account_id.to_string();
        let table_name = table_name.to_string();
        let ttl_attribute = ttl_attribute.to_string();
        Box::pin(async move {
            Self::validate_account_id(&account_id)?;
            let (table_id,): (String,) = sqlx::query_as(
                "SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2",
            )
            .bind(account_id)
            .bind(table_name)
            .fetch_one(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let data_table = data::data_table_name(&table_id);

            let now_epoch = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();

            let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
            let now_i64 = i64::try_from(now_epoch).unwrap_or(i64::MAX);

            let sql = format!(
                "SELECT item_data FROM {data_table} \
                 WHERE (item_data->$1->>'N')::BIGINT BETWEEN 1 AND $2 \
                 ORDER BY (item_data->$1->>'N')::BIGINT \
                 LIMIT $3"
            );
            let rows: Vec<(serde_json::Value,)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                .bind(&ttl_attribute)
                .bind(now_i64)
                .bind(limit_i64)
                .fetch_all(&self.data_pool)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;

            rows.into_iter().map(|(v,)| data::json_to_item(v)).collect()
        })
    }

    fn all_active_tables(&self) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>> {
        Box::pin(async move {
            let rows: Vec<(String, String)> = sqlx::query_as(
                "SELECT account_id, table_name FROM tables \
                 WHERE table_status = 'ACTIVE' ORDER BY account_id, table_name",
            )
            .fetch_all(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            Ok(rows)
        })
    }
}
