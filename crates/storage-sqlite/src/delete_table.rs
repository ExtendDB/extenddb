// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `delete_table` implementation for `SqliteEngine`.
//!
//! With `control_plane_delay_seconds < 1` the table and its data tables are
//! dropped immediately; otherwise the table is marked DELETING with a scheduled
//! transition that the control-plane worker completes.

use extenddb_core::types::{DeleteTableInput, TableDescription, TableStatus};
use extenddb_storage::error::StorageError;

use crate::sqlite_util::format_timestamp;
use crate::store::SqliteEngine;
use crate::table_helpers::{INDEX_COLUMNS, IndexRow, TABLE_COLUMNS, TableRow};

impl SqliteEngine {
    pub(crate) async fn delete_table_impl(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;

        // The status lookup runs inside the write transaction, so two
        // DeleteTable calls on one table are serialized: the second reads the
        // row the first committed (DELETING, or gone) rather than the ACTIVE
        // row both would otherwise read before either wrote. A DELETING row is
        // fetched too, so DeleteTable of a table that is already being deleted
        // is refused as the service refuses it, not answered as a table that
        // does not exist.
        let _writer = self.write_lock.lock().await;
        let mut tx = self
            .pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row: Option<TableRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {TABLE_COLUMNS} FROM tables WHERE account_id = ? AND table_name = ? \
             AND table_status IN ('ACTIVE', 'CREATING', 'DELETING')"
        )))
        .bind(account_id)
        .bind(&input.table_name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let row = row.ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;
        if row.table_status == "DELETING" {
            // Already scheduled for removal by the control-plane worker:
            // nothing to change. The service answers a DeleteTable of a table
            // that is already being deleted as a table still in use (measured
            // 2026-10-25, 2026-10-30 and 2026-11-30).
            return Err(StorageError::TableBeingDeleted(input.table_name.clone()));
        }
        // A vector index with `backfilling` set is an UpdateTable build in
        // flight (the with-table path never sets the column), and the service
        // refuses to delete the table underneath one, before it looks at
        // deletion protection (measured in us-east-1 on 2026-12-12). The
        // refusal clears when the index flips ACTIVE or its create is
        // cancelled; a build whose process died keeps it until recovery
        // rebuilds the index. Checked inside the immediate transaction that
        // also does the delete or the DELETING flip below, so a build whose
        // catalog row commits while this call waits on the write lock is
        // still caught: the check and the writes are atomic against a
        // concurrent UpdateTable.
        Self::refuse_if_index_build_in_flight(&mut tx, &row.table_id).await?;
        // Inside the window of an UpdateTable change, ahead of deletion
        // protection (measured 2026-12-24).
        if let Some(change) = Self::window_change(&mut tx, &row.table_id).await? {
            return Err(extenddb_storage::util::refuse_delete_in_window(
                &input.table_name,
                &change,
            ));
        }
        if row.deletion_protection_enabled {
            return Err(StorageError::DeletionProtected(row.table_arn.clone()));
        }

        // A restore target (CREATING with no scheduled transition) is being
        // filled by RestoreTableFromBackup. The service refuses to delete a
        // table it is still creating, and deleting this one would make the
        // restore fail part-way; refuse until the restore finishes. An
        // abandoned target is removed by the restore sweep, not here.
        if row.table_status == "CREATING" {
            let restoring: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM tables WHERE table_id = ? \
                 AND table_status = 'CREATING' AND status_transition_at IS NULL)",
            )
            .bind(&row.table_id)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            if restoring {
                return Err(StorageError::IndexesInUse(format!(
                    "Attempt to change a resource which is still in use: Table is being \
                     restored: {}",
                    row.table_name
                )));
            }
        }

        let index_rows: Vec<IndexRow> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT {INDEX_COLUMNS} FROM indexes WHERE table_id = ?"
        )))
        .bind(&row.table_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let delay_secs: f64 = sqlx::query_scalar::<_, String>(
            "SELECT value FROM settings WHERE key = 'control_plane_delay_seconds'",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(crate::DEFAULT_CONTROL_PLANE_DELAY_SECONDS);

        let index_ids: Vec<String> = index_rows.iter().map(|r| r.index_id.clone()).collect();
        let table_id = row.table_id.clone();
        let table_arn = row.table_arn.clone();

        if delay_secs < 1.0 {
            sqlx::query("DELETE FROM tags WHERE resource_arn = ?")
                .bind(&table_arn)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            // CASCADE removes indexes, stream shards/records.
            sqlx::query("DELETE FROM tables WHERE table_id = ?")
                .bind(&table_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            for idx_id in &index_ids {
                Self::drop_index_data_table(&mut tx, idx_id).await?;
            }
            Self::drop_data_table(&mut tx, &table_id).await?;
            // Drop any still-pending GSI propagation rows for this table in the
            // same transaction that drops the tables, so the worker doesn't
            // waste a claim→deserialize→skip cycle on now-orphaned rows.
            sqlx::query("DELETE FROM gsi_pending WHERE table_id = ?")
                .bind(&table_id)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        } else {
            let transition = format_timestamp(
                time::OffsetDateTime::now_utc() + time::Duration::seconds_f64(delay_secs),
            );
            sqlx::query(
                "UPDATE tables SET table_status = 'DELETING', status_transition_at = ? \
                 WHERE account_id = ? AND table_name = ?",
            )
            .bind(&transition)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
            tx.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            self.control_plane_notify.notify_one();
        }

        let desc = self.build_table_description_from_row(account_id, row, index_rows)?;
        Ok(TableDescription {
            table_status: TableStatus::Deleting,
            ..desc
        })
    }

    /// Refuse the operation while any UpdateTable-created vector index build is
    /// in flight on the table (`backfilling IS NOT NULL`; the with-table path
    /// never sets the column). Must be called inside a `BEGIN IMMEDIATE`
    /// transaction so the answer is atomic with the caller's own writes.
    async fn refuse_if_index_build_in_flight(
        tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
        table_id: &str,
    ) -> Result<(), StorageError> {
        let in_flight: Option<(i64,)> = sqlx::query_as(
            "SELECT 1 FROM vector_indexes WHERE table_id = ? AND backfilling IS NOT NULL LIMIT 1",
        )
        .bind(table_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        if in_flight.is_some() {
            // The service's text for this refusal, shared with the PostgreSQL
            // backend (measured in us-east-1 on 2026-12-12).
            return Err(extenddb_storage::util::delete_table_index_build_in_flight());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use extenddb_core::types::{DeleteTableInput, TimeToLiveStatus, UpdateTableInput};
    use extenddb_storage::error::StorageError;
    use extenddb_storage::{MetadataEngine, TableEngine};
    use serde_json::json;

    use crate::SqliteEngine;

    const ACCOUNT: &str = "000000000000";
    const CONCURRENT: usize = 10;

    /// An engine holding one ACTIVE table `t` and the given control-plane delay.
    async fn engine_with_table(delay: &str) -> SqliteEngine {
        let engine = SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
            .await
            .expect("engine");
        crate::migrations::apply_for_tests(&engine.pool).await;
        sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES (?, 'default')")
            .bind(ACCOUNT)
            .execute(&engine.pool)
            .await
            .expect("account");
        // Created ACTIVE at once; the delay under test is set afterwards.
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', '0')",
        )
        .execute(&engine.pool)
        .await
        .expect("delay");
        let input = serde_json::from_value(json!({
            "TableName": "t",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .expect("input");
        engine
            .create_table_impl(ACCOUNT, input, false)
            .await
            .expect("create");
        sqlx::query("UPDATE settings SET value = ? WHERE key = 'control_plane_delay_seconds'")
            .bind(delay)
            .execute(&engine.pool)
            .await
            .expect("delay");
        engine
    }

    /// An engine with one ACTIVE table `t`, whose catalog row is then set to
    /// DELETING directly: the window a slow data drop would hold open.
    async fn engine_with_deleting_table() -> SqliteEngine {
        let engine = engine_with_table("0").await;
        sqlx::query("UPDATE tables SET table_status = 'DELETING' WHERE table_name = 't'")
            .execute(&engine.pool)
            .await
            .expect("mark DELETING");
        engine
    }

    /// A second DeleteTable during the window reports the table as being
    /// deleted, not as absent, and leaves the row in place.
    #[tokio::test]
    async fn a_second_delete_table_during_the_window_is_table_being_deleted() {
        let engine = engine_with_deleting_table().await;
        let err = engine
            .delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: "t".to_owned(),
                },
            )
            .await
            .expect_err("DeleteTable on a DELETING table");
        assert!(
            matches!(&err, StorageError::TableBeingDeleted(name) if name == "t"),
            "expected TableBeingDeleted(\"t\"), got {err:?}"
        );
        let status: String =
            sqlx::query_scalar("SELECT table_status FROM tables WHERE table_name = 't'")
                .fetch_one(&engine.pool)
                .await
                .expect("row still present");
        assert_eq!(status, "DELETING");
    }

    /// UpdateTable during the window reports the table as being deleted,
    /// not with the sentence for the other non-ACTIVE statuses.
    #[tokio::test]
    async fn update_table_during_the_window_is_table_being_deleted() {
        let engine = engine_with_deleting_table().await;
        let update: UpdateTableInput = serde_json::from_value(json!({
            "TableName": "t",
            "DeletionProtectionEnabled": true
        }))
        .expect("update");
        let err = engine
            .update_table(ACCOUNT, update)
            .await
            .expect_err("UpdateTable on a DELETING table");
        assert!(
            matches!(&err, StorageError::TableBeingDeleted(name) if name == "t"),
            "expected TableBeingDeleted(\"t\"), got {err:?}"
        );
    }

    /// A CREATING table that is not a restore target is refused as being
    /// created, from the read that refuses it.
    #[tokio::test]
    async fn update_table_on_a_creating_table_is_table_being_created() {
        let engine = engine_with_deleting_table().await;
        sqlx::query("UPDATE tables SET table_status = 'CREATING' WHERE table_name = 't'")
            .execute(&engine.pool)
            .await
            .expect("mark CREATING");
        let update: UpdateTableInput = serde_json::from_value(json!({
            "TableName": "t",
            "DeletionProtectionEnabled": true
        }))
        .expect("update");
        let err = engine
            .update_table(ACCOUNT, update)
            .await
            .expect_err("UpdateTable on a CREATING table");
        assert!(
            matches!(&err, StorageError::TableBeingCreated(name) if name == "t"),
            "expected TableBeingCreated(\"t\"), got {err:?}"
        );
    }

    /// UpdateTimeToLive by the status of `t`'s catalog row, each row on a fresh
    /// engine. DELETING is admitted beside ACTIVE in both directions, the way
    /// the service runs its ordinary TTL rules in the window (measured
    /// 2026-10-25), and the write leaves the status alone. A CREATING table
    /// keeps `TableNotActive` and a missing one `TableNotFound`, ExtendDB's
    /// current answers: the service answers `ResourceNotFoundException` for a
    /// CREATING table (measured 2026-11-20).
    #[tokio::test]
    async fn update_ttl_by_table_status() {
        // (status of `t`, table named, the calls' `enabled` in order, the TTL
        // description after them or the last call's error)
        type Row = (
            &'static str,
            &'static str,
            &'static [bool],
            Result<(TimeToLiveStatus, Option<&'static str>), &'static str>,
        );
        let rows: [Row; 4] = [
            (
                "DELETING",
                "t",
                &[true],
                Ok((TimeToLiveStatus::Enabled, Some("ttl"))),
            ),
            (
                "DELETING",
                "t",
                &[true, false],
                Ok((TimeToLiveStatus::Disabled, None)),
            ),
            ("CREATING", "t", &[true], Err("TableNotActive(\"t\")")),
            (
                "DELETING",
                "absent",
                &[true],
                Err("TableNotFound(\"absent\")"),
            ),
        ];
        for (status, table, calls, expected) in rows {
            let row = format!("{status} {table} {calls:?}");
            let engine = engine_with_deleting_table().await;
            sqlx::query("UPDATE tables SET table_status = ? WHERE table_name = 't'")
                .bind(status)
                .execute(&engine.pool)
                .await
                .expect("set the status");
            let (last, earlier) = calls.split_last().expect("one call at least");
            for &enabled in earlier {
                engine
                    .update_ttl(ACCOUNT, table, "ttl", enabled)
                    .await
                    .unwrap_or_else(|e| panic!("{row}: an earlier call failed: {e:?}"));
            }
            let result = engine.update_ttl(ACCOUNT, table, "ttl", *last).await;
            match expected {
                Ok(described) => {
                    result.unwrap_or_else(|e| panic!("{row}: {e:?}"));
                    let desc = engine
                        .describe_ttl(ACCOUNT, table)
                        .await
                        .expect("the TTL description");
                    assert_eq!(
                        (desc.time_to_live_status, desc.attribute_name.as_deref()),
                        described,
                        "{row}"
                    );
                }
                Err(error) => assert_eq!(format!("{:?}", result.expect_err(&row)), error, "{row}"),
            }
            let after: String =
                sqlx::query_scalar("SELECT table_status FROM tables WHERE table_name = 't'")
                    .fetch_one(&engine.pool)
                    .await
                    .expect("row still present");
            assert_eq!(after, status, "{row}: the write must not change the status");
        }
    }

    /// `CONCURRENT` DeleteTables on `t` at once; each takes the write lock
    /// before it reads the table.
    async fn delete_concurrently(
        engine: &SqliteEngine,
    ) -> Vec<Result<extenddb_core::types::TableDescription, extenddb_storage::error::StorageError>>
    {
        futures::future::join_all((0..CONCURRENT).map(|_| {
            engine.delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: "t".to_owned(),
                },
            )
        }))
        .await
    }

    /// With a control-plane delay the table goes to DELETING: exactly one
    /// concurrent DeleteTable succeeds and the rest are refused as in use,
    /// the split the service and PostgreSQL give.
    #[tokio::test]
    async fn concurrent_deletes_of_one_table_let_exactly_one_through() {
        let engine = engine_with_table("5").await;
        let results = delete_concurrently(&engine).await;
        let ok = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(ok, 1, "{} of {CONCURRENT} succeeded", ok);
        for r in results.iter().filter_map(|r| r.as_ref().err()) {
            assert!(
                matches!(r, StorageError::TableBeingDeleted(name) if name == "t"),
                "{r:?}"
            );
        }
    }

    /// With no delay the first DeleteTable removes the table; the rest find
    /// it gone rather than answering 200 for a delete they did not perform.
    #[tokio::test]
    async fn concurrent_immediate_deletes_let_exactly_one_through() {
        let engine = engine_with_table("0").await;
        let results = delete_concurrently(&engine).await;
        let ok = results.iter().filter(|r| r.is_ok()).count();
        assert_eq!(ok, 1, "{} of {CONCURRENT} succeeded", ok);
        for r in results.iter().filter_map(|r| r.as_ref().err()) {
            assert!(
                matches!(r, extenddb_storage::error::StorageError::TableNotFound(_)),
                "{r:?}"
            );
        }
    }

    /// The service's DeleteTable answer while an UpdateTable builds a vector
    /// index (measured in us-east-1 on 2026-12-12).
    const BUILD_IN_FLIGHT: &str = "Attempt to change a resource which is still in use: Cannot \
                                   delete table while indexes are being created, updated, or \
                                   deleted.";

    /// Give table `t` a vector index in the given build state, as UpdateTable
    /// and its build leave the catalog row.
    async fn add_vector_index(engine: &SqliteEngine, status: &str, backfilling: Option<i64>) {
        add_vector_index_to(engine, "t", status, backfilling).await;
    }

    async fn add_vector_index_to(
        engine: &SqliteEngine,
        table: &str,
        status: &str,
        backfilling: Option<i64>,
    ) {
        sqlx::query(
            "INSERT INTO vector_indexes \
             (table_id, index_id, index_name, dimensions, distance_function, vector_attribute, \
              projection, index_status, backfilling) \
             SELECT table_id, 'vix-' || table_name, 'vix', 3, 'COSINE', ?, ?, ?, ? \
             FROM tables WHERE table_name = ?",
        )
        .bind(json!({"AttributeName": "embedding"}).to_string())
        .bind(json!({"ProjectionType": "ALL"}).to_string())
        .bind(status)
        .bind(backfilling)
        .bind(table)
        .execute(&engine.pool)
        .await
        .expect("insert the vector index row");
    }

    async fn delete_t(
        engine: &SqliteEngine,
    ) -> Result<extenddb_core::types::TableDescription, StorageError> {
        engine
            .delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: "t".to_owned(),
                },
            )
            .await
    }

    /// While the build is allocating (`backfilling` 0) or backfilling (1),
    /// DeleteTable is refused with the service's text on both the immediate
    /// and the deferred path, and the table stays ACTIVE. Once the build
    /// flips the index ACTIVE, the same request deletes the table.
    #[tokio::test]
    async fn delete_table_during_a_vector_index_build_is_refused_with_the_service_text() {
        for delay in ["0", "5"] {
            for backfilling in [0, 1] {
                let engine = engine_with_table(delay).await;
                add_vector_index(&engine, "CREATING", Some(backfilling)).await;
                let case = format!("delay {delay}, backfilling {backfilling}");
                match delete_t(&engine).await {
                    Err(StorageError::IndexesInUse(message)) => {
                        assert_eq!(message, BUILD_IN_FLIGHT, "{case}");
                    }
                    other => panic!("{case}: expected IndexesInUse, got {other:?}"),
                }
                let status: String =
                    sqlx::query_scalar("SELECT table_status FROM tables WHERE table_name = 't'")
                        .fetch_one(&engine.pool)
                        .await
                        .expect("the refused table is still there");
                assert_eq!(status, "ACTIVE", "{case}");

                sqlx::query(
                    "UPDATE vector_indexes SET index_status = 'ACTIVE', backfilling = NULL",
                )
                .execute(&engine.pool)
                .await
                .expect("flip the index ACTIVE");
                delete_t(&engine)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: delete after the build: {e:?}"));
            }
        }
    }

    /// Deletion protection does not change the answer during a build: the
    /// service refuses with the in-use text, not the protection
    /// ValidationException (measured in us-east-1 on 2026-12-12). Once the
    /// index is ACTIVE, the protection refusal applies.
    #[tokio::test]
    async fn a_protected_table_with_a_vector_build_gets_the_in_use_text() {
        for delay in ["0", "5"] {
            for backfilling in [0, 1] {
                let engine = engine_with_table(delay).await;
                sqlx::query("UPDATE tables SET deletion_protection_enabled = 1")
                    .execute(&engine.pool)
                    .await
                    .expect("protect the table");
                add_vector_index(&engine, "CREATING", Some(backfilling)).await;
                let case = format!("delay {delay}, backfilling {backfilling}");
                match delete_t(&engine).await {
                    Err(StorageError::IndexesInUse(message)) => {
                        assert_eq!(message, BUILD_IN_FLIGHT, "{case}");
                    }
                    other => panic!("{case}: expected IndexesInUse, got {other:?}"),
                }
                sqlx::query(
                    "UPDATE vector_indexes SET index_status = 'ACTIVE', backfilling = NULL",
                )
                .execute(&engine.pool)
                .await
                .expect("flip the index ACTIVE");
                match delete_t(&engine).await {
                    Err(StorageError::DeletionProtected(_)) => {}
                    other => panic!("{case}: expected DeletionProtected, got {other:?}"),
                }
            }
        }
    }

    /// A build on another table does not hold this table's delete up.
    #[tokio::test]
    async fn a_build_on_another_table_does_not_refuse_the_delete() {
        for delay in ["0", "5"] {
            let engine = engine_with_table(delay).await;
            let input = serde_json::from_value(json!({
                "TableName": "u",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .expect("input");
            engine
                .create_table_impl(ACCOUNT, input, false)
                .await
                .expect("create u");
            add_vector_index_to(&engine, "u", "CREATING", Some(1)).await;
            delete_t(&engine)
                .await
                .unwrap_or_else(|e| panic!("delay {delay}: delete of t: {e:?}"));
        }
    }
}
