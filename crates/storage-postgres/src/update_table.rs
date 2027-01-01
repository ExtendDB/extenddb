// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `update_table` implementation for `PostgresEngine`.

use extenddb_core::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, TableDescription, UpdateTableInput,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{
    StoredCapacity, TableThroughputRecord, answer_status, building_refuses,
    capacity_change_in_window, changes_capacity, effective_attribute_definitions, enters_updating,
    refuse_unless_active, table_class_updates, warm_throughput_record_for_create,
};

use crate::PostgresEngine;
use crate::catalog_json::{from_catalog_json, to_catalog_json};
use crate::data::gsi_build::{
    GsiBuild, build_gsis, drop_gsi_tables, index_still_building, is_transient, remove_failed_build,
};

/// Give back the build holds a failed `UpdateTable` took.
///
/// A hold stops the propagation queue claiming anything for its table, so one left
/// behind pauses that table's index propagation until recovery notices. Failures to
/// release are logged rather than propagated: the request has already failed, and the
/// orphan sweep is the backstop.
async fn release_taken_holds(
    data_pool: &sqlx::PgPool,
    table_id: &str,
    taken_holds: &[String],
    table_name: &str,
) {
    for index_id in taken_holds {
        if let Err(release) =
            crate::data::vector_index::release_hold(data_pool, table_id, index_id).await
        {
            tracing::error!(
                "could not release a build hold after a failed UpdateTable on '{table_name}'; \
                 the table's index propagation stays paused until the orphan sweep clears it: \
                 {release}"
            );
        }
    }
}

/// Store the `ProvisionedThroughput` of each `GlobalSecondaryIndexUpdates`
/// `Update` as the index's throughput, in the shape the create path writes,
/// inside the caller's catalog transaction. The engine has checked the units,
/// that the table is PROVISIONED before and after the request, and that the
/// index exists. An `Update` naming no GSI of the table (one removed since
/// that check) is `IndexNotFound`.
async fn store_index_throughput_updates(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: &str,
    input: &extenddb_core::types::UpdateTableInput,
) -> Result<(), StorageError> {
    for update in input
        .global_secondary_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.update.as_ref())
    {
        let Some(pt) = update.provisioned_throughput_units() else {
            continue;
        };
        let stored =
            serde_json::to_value(&pt).map_err(|e| StorageError::Internal(e.to_string()))?;
        let written = sqlx::query(
            "UPDATE indexes SET provisioned_throughput = $1 \
             WHERE table_id = $2 AND index_name = $3 AND index_type = 'GSI'",
        )
        .bind(&stored)
        .bind(table_id)
        .bind(&update.index_name)
        .execute(&mut **tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        if written.rows_affected() == 0 {
            return Err(StorageError::IndexNotFound(update.index_name.clone()));
        }
    }
    Ok(())
}

/// Refuse a GSI Create, or a Delete of a GSI other than the one building, while
/// a GSI on the table is `CREATING`.
async fn refuse_while_building(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table_id: &str,
    updates: &[extenddb_core::types::GlobalSecondaryIndexUpdate],
) -> Result<(), StorageError> {
    let building: Vec<String> = sqlx::query_scalar(
        "SELECT index_name FROM indexes WHERE table_id = $1 AND index_status = 'CREATING'",
    )
    .bind(table_id)
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    if building_refuses(&building, updates) {
        return Err(StorageError::LimitExceeded(
            extenddb_core::types::ONLINE_INDEX_LIMIT.to_owned(),
        ));
    }
    Ok(())
}

/// Refuse a new index whose name is already taken on this table, whatever index
/// family holds it.
///
/// CreateTable enforces uniqueness across secondary and vector index names
/// together, in one place. UpdateTable builds each family's create path
/// separately, and each one used to consult only its own catalog table, so a GSI
/// and a vector index could end up sharing a name on the same table, and with it
/// a single index ARN.
///
/// The service answers a name that another family holds with the text it gives
/// a name that the same family holds (measured 2026-12-18).
async fn ensure_index_name_free(
    conn: &mut sqlx::PgConnection,
    table_id: &str,
    index_name: &str,
) -> Result<(), StorageError> {
    let taken: Option<(String,)> = sqlx::query_as(
        "SELECT index_name FROM indexes WHERE table_id = $1 AND index_name = $2 \
         UNION ALL \
         SELECT index_name FROM vector_indexes WHERE table_id = $1 AND index_name = $2",
    )
    .bind(table_id)
    .bind(index_name)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    if taken.is_some() {
        return Err(StorageError::IndexAlreadyExists(index_name.to_owned()));
    }
    Ok(())
}

/// Whether the `tables` row a statement reads is a restore target, in that
/// statement's own snapshot.
const RESTORE_TARGET: &str =
    "EXISTS (SELECT 1 FROM table_restores r WHERE r.table_id = tables.table_id)";

impl PostgresEngine {
    /// Core implementation of `update_table` (REQ-CTRL-003).
    pub(crate) async fn update_table_impl(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> Result<TableDescription, StorageError> {
        Self::validate_account_id(account_id)?;
        // READ COMMITTED is pinned here rather than inherited from the server's
        // default_transaction_isolation: the status pre-read below is this
        // transaction's first statement, and under REPEATABLE READ it would fix
        // the snapshot the FOR UPDATE read then has to use, so a row updated
        // after that snapshot would make the locked read fail with 40001
        // instead of returning the current version.
        let mut tx = self
            .pool
            .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED")
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // Refuse a table whose status is already not ACTIVE without waiting for
        // the row lock.
        //
        // The delete poller claims a DELETING catalog row with FOR UPDATE SKIP
        // LOCKED and holds that row lock while its data drop waits out a 3 s
        // lock_timeout. The locked read below queued behind the poller's attempt
        // for as long as it ran, then read DELETING and refused, so the refusal
        // took up to the poller's whole wait to arrive. A plain SELECT takes no
        // row lock and never queues behind one, so this read answers in the time
        // of one round trip.
        //
        // It refuses early and never applies a request. A table it reads as
        // ACTIVE falls through to the locked read, whose status check is the one
        // the request acts on, so a status that changes between the two reads is
        // still caught there. A missing row is left to the locked read as well:
        // a CreateTable committing between the two reads has to be seen, and the
        // locked read reports TableNotFound for a table still absent. Both reads
        // are READ COMMITTED, so each takes its own snapshot and the second sees
        // whatever committed after the first.
        //
        // Both reads refuse through `refuse_unless_active`, so a status both
        // reads see gets the same answer. The answer differs when the row
        // changes after this read and before the locked read returns, as when
        // this read runs while an uncommitted activation or delete holds the row
        // lock. A CREATING row that becomes ACTIVE is refused here, where the
        // locked read would apply the request. A DELETING row that is removed
        // is refused here, where the locked read would report TableNotFound.
        let early_status: Option<(String, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT table_status, {RESTORE_TARGET} FROM tables \
             WHERE account_id = $1 AND table_name = $2"
        )))
        .bind(account_id)
        .bind(&input.table_name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
        if let Some((status, restore_target)) = &early_status {
            refuse_unless_active(status, *restore_target, &input.table_name)?;
        }

        // Lock the row and fetch table_id, key_schema, attribute_definitions,
        // the stored billing mode, throughput and class change times, and
        // NOW(), the start of this transaction on the database clock.
        //
        // `stored_billing_mode` is read once here and threaded through every
        // later check that needs it, matching the SQLite backend. Re-querying it
        // per check cost extra round trips and, because the row is already
        // locked, could never return a different answer.
        // `in_window` compares `status_transition_at` with the clock that
        // wrote it, under the lock that a concurrent change waits for.
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            serde_json::Value,
            serde_json::Value,
            Option<String>,
            Option<serde_json::Value>,
            Option<String>,
            Option<bool>,
            f64,
            Option<String>,
            Option<serde_json::Value>,
            bool,
        )> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT table_status, table_id, key_schema, attribute_definitions, billing_mode, \
             provisioned_throughput, table_class, status_transition_at > NOW() AS in_window, \
             EXTRACT(EPOCH FROM NOW())::FLOAT8, table_class_updates, on_demand_throughput, \
             {RESTORE_TARGET} FROM tables WHERE account_id = $1 AND table_name = $2 FOR UPDATE"
        )))
        .bind(account_id)
        .bind(&input.table_name)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;

        let (
            status,
            table_id,
            ks_json,
            ad_json,
            stored_billing_mode,
            stored_throughput,
            stored_table_class,
            in_window,
            now,
            stored_class_updates,
            stored_on_demand,
            restore_target,
        ) = row.ok_or_else(|| StorageError::TableNotFound(input.table_name.clone()))?;
        refuse_unless_active(&status, restore_target, &input.table_name)?;

        // A table holding vector indexes cannot leave PAY_PER_REQUEST. Same
        // message as CreateTable's rejection, and the same rule seen from the
        // stored state rather than from the request, so it is checked here under
        // the row lock where the current index set is readable.
        //
        // This is one of the two directions the rule has. SQLite also refuses
        // adding a vector index when the request's net billing mode is not
        // PAY_PER_REQUEST; that guard belongs with the create path, which this
        // backend refuses outright for now, so porting it here would be an
        // unreachable second refusal with different wording. It lands with the
        // create path.
        //
        // Both backends count the stored rows before this request's deletes are
        // applied, so switching to PROVISIONED and deleting the last vector index
        // in one call is refused. The service evaluates the net effect of a
        // request rather than its starting state, so it would probably accept
        // that combination. Same answer on both backends, so it is a shared
        // conformance question rather than a difference between them.
        if matches!(input.billing_mode, Some(BillingMode::Provisioned)) {
            let vector_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM vector_indexes WHERE table_id = $1")
                    .bind(&table_id)
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            if vector_count > 0 {
                // Two measured shapes, two strings. A plain switch reports the
                // create-side rule; a switch that also carries VectorIndexUpdates
                // reports its own message, measured 2026-08-19 on a switch combined
                // with deleting the last vector index, which the service refuses
                // even though the net state would carry none.
                //
                // `handle_update_table` answers a switch beside a vector index
                // Create or Delete with the second text before the table is read
                // (measured 2026-12-15), so only a direct call of this store
                // reaches this choice with VectorIndexUpdates.
                let message = if input
                    .vector_index_updates
                    .as_ref()
                    .is_some_and(|u| !u.is_empty())
                {
                    extenddb_core::types::VECTOR_TABLE_REQUIRES_PAY_PER_REQUEST_MODE
                } else {
                    extenddb_core::types::VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST
                };
                return Err(StorageError::Validation(message.to_owned()));
            }
        }

        // The other direction of the same rule: a vector index cannot be ADDED to a
        // table that is provisioned. Measured 2026-08-19 against a live PROVISIONED
        // table, which returned the identical string, so both directions share one
        // constant.
        //
        // The check is on the request's NET billing mode rather than the table's
        // stored mode, because an UpdateTable that switches to PAY_PER_REQUEST and
        // creates the index in one call was measured to succeed. That is the same
        // net-effect evaluation the index-count cap uses, and it is why the
        // request's own billing mode wins when it carries one.
        //
        // Deliberately not in stage one: the guard belongs with the create path,
        // because before that path existed this would have been an unreachable
        // second refusal with different wording from the one that did fire.
        let creates_vector_index = input
            .vector_index_updates
            .as_ref()
            .is_some_and(|updates| updates.iter().any(|u| u.create.is_some()));
        if creates_vector_index {
            let net_pay_per_request = match input.billing_mode {
                Some(mode) => mode == BillingMode::PayPerRequest,
                None => stored_billing_mode.as_deref() == Some("PAY_PER_REQUEST"),
            };
            if !net_pay_per_request {
                return Err(StorageError::Validation(
                    extenddb_core::types::VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST.to_owned(),
                ));
            }
        }

        // Reject ProvisionedThroughput when the effective billing mode is
        // PAY_PER_REQUEST. The effective mode is the requested billing_mode when
        // the request changes it, otherwise the table's current mode. Real
        // DynamoDB returns "Neither ReadCapacityUnits nor WriteCapacityUnits can
        // be specified when BillingMode is PAY_PER_REQUEST". This is checked
        // here, under the FOR UPDATE row lock, because it depends on the table's
        // current billing mode (a stateless engine-layer check would race with a
        // concurrent billing-mode change). The engine layer already rejects the
        // explicit `BillingMode=PAY_PER_REQUEST + ProvisionedThroughput` combo;
        // this additionally covers the omitted-BillingMode case on a table that
        // is already PAY_PER_REQUEST.
        if input.provisioned_throughput.is_some() {
            let effective_ppr = match input.billing_mode {
                Some(BillingMode::PayPerRequest) => true,
                Some(BillingMode::Provisioned) => false,
                None => stored_billing_mode.as_deref() == Some("PAY_PER_REQUEST"),
            };
            if effective_ppr {
                return Err(StorageError::Validation(
                    "One or more parameter values were invalid: Neither ReadCapacityUnits nor WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST".to_owned(),
                ));
            }
        }

        // The description parses the same value. A value it cannot parse
        // stops the request here, before any write.
        let stored_throughput: Option<TableThroughputRecord> = stored_throughput
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        // No-op rejection: setting same billing mode to PROVISIONED with same
        // throughput values is rejected by DynamoDB. This check runs under the
        // FOR UPDATE lock to eliminate the TOCTOU race that existed when the
        // check was in the engine layer.
        if matches!(input.billing_mode, Some(BillingMode::Provisioned))
            && let Some(ref pt) = input.provisioned_throughput
        {
            let is_provisioned = stored_billing_mode.as_deref() == Some("PROVISIONED")
                || stored_billing_mode.is_none();
            let current = stored_throughput.unwrap_or_default();

            if is_provisioned
                && current.read_capacity_units == pt.read_capacity_units
                && current.write_capacity_units == pt.write_capacity_units
            {
                return Err(StorageError::NoOpUpdate(format!(
                    "The provisioned throughput for the table will not change. \
                         The requested value equals the current value. \
                         Current ReadCapacityUnits provisioned for the table: {}. \
                         Requested ReadCapacityUnits: {}. \
                         Current WriteCapacityUnits provisioned for the table: {}. \
                         Requested WriteCapacityUnits: {}.",
                    current.read_capacity_units,
                    pt.read_capacity_units,
                    current.write_capacity_units,
                    pt.write_capacity_units
                )));
            }
        }

        // Of capacity changes sent at the same moment, the first to take the
        // row lock opens the window and the others read it here.
        let stored = StoredCapacity {
            pay_per_request: stored_billing_mode.as_deref() == Some("PAY_PER_REQUEST"),
            units: stored_throughput
                .map_or((0, 0), |r| (r.read_capacity_units, r.write_capacity_units)),
            table_class: stored_table_class.as_deref(),
        };
        if in_window == Some(true) && changes_capacity(&input, &stored) {
            return Err(capacity_change_in_window(&input.table_name));
        }
        // Counted under the row lock and on the database clock, as the
        // UPDATING window below, so of class changes sent at the same moment
        // no more than the limit apply.
        let updating = if in_window == Some(true) && input.table_class.is_some() {
            Some(Self::control_plane_delay_secs(&mut tx).await?)
        } else {
            None
        };
        #[allow(clippy::cast_possible_truncation)]
        let (class_updates, class_refusal) = match table_class_updates(
            &input,
            stored.table_class,
            stored_class_updates.as_deref(),
            now.floor() as i64,
            updating,
        ) {
            Ok(updates) => (updates, None),
            Err((refusal, store)) => (store, Some(refusal)),
        };
        // Written ahead of the other columns, so that a refusal commits this
        // value alone.
        if let Some(updates) = &class_updates {
            sqlx::query(
                "UPDATE tables SET table_class_updates = $1 \
                 WHERE account_id = $2 AND table_name = $3",
            )
            .bind(updates)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        }
        if let Some(refusal) = class_refusal {
            tx.commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            return Err(refusal);
        }
        let opens_window = enters_updating(&input, &stored);

        // The end of the UPDATING window this request opens, written to
        // `status_transition_at` below. It is on the database clock, which
        // `transition_in_secs` reads it with.
        let updating_until = if opens_window {
            let delay_secs = Self::control_plane_delay_secs(&mut tx).await?;
            (delay_secs > 0.0).then_some(now + delay_secs)
        } else {
            None
        };

        // Apply billing mode change.
        if let Some(bm) = &input.billing_mode {
            let bm_str = match bm {
                BillingMode::Provisioned => "PROVISIONED",
                BillingMode::PayPerRequest => "PAY_PER_REQUEST",
            };
            sqlx::query(
                "UPDATE tables SET billing_mode = $1 WHERE account_id = $2 AND table_name = $3",
            )
            .bind(bm_str)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Apply provisioned throughput change.
        if let Some(pt) = &input.provisioned_throughput {
            let record = TableThroughputRecord::for_update(
                stored_throughput,
                stored_billing_mode.as_deref() != Some("PAY_PER_REQUEST"),
                pt,
                updating_until,
            );
            let pt_json =
                serde_json::to_value(record).map_err(|e| StorageError::Internal(e.to_string()))?;
            sqlx::query("UPDATE tables SET provisioned_throughput = $1 WHERE account_id = $2 AND table_name = $3")
                .bind(&pt_json)
                .bind(account_id)
                .bind(&input.table_name)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Apply deletion protection change.
        if let Some(dp) = input.deletion_protection_enabled {
            sqlx::query("UPDATE tables SET deletion_protection_enabled = $1 WHERE account_id = $2 AND table_name = $3")
                .bind(dp)
                .bind(account_id)
                .bind(&input.table_name)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Apply stream specification change (enable/disable streams). The
        // shard changes run once the catalog has committed.
        let pending_stream = match &input.stream_specification {
            Some(spec) => Some(
                self.apply_stream_specification(
                    &mut tx,
                    account_id,
                    &input.table_name,
                    &table_id,
                    spec,
                )
                .await?,
            ),
            None => None,
        };

        // Apply table class change.
        if let Some(tc) = &input.table_class {
            sqlx::query(
                "UPDATE tables SET table_class = $1 WHERE account_id = $2 AND table_name = $3",
            )
            .bind(tc)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // Apply on-demand throughput change, merged over the ceilings read
        // under the row lock, as the description parses them.
        let stored_on_demand = stored_on_demand.and_then(|v| serde_json::from_value(v).ok());
        if let Some(odt) = input.on_demand_after(stored.pay_per_request, stored_on_demand.as_ref())
        {
            let odt_json =
                serde_json::to_value(&odt).map_err(|e| StorageError::Internal(e.to_string()))?;
            sqlx::query(
                "UPDATE tables SET on_demand_throughput = $1 \
                 WHERE account_id = $2 AND table_name = $3",
            )
            .bind(&odt_json)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        if let Some(at) = updating_until {
            sqlx::query(
                "UPDATE tables SET status_transition_at = to_timestamp($1) \
                 WHERE account_id = $2 AND table_name = $3",
            )
            .bind(at)
            .bind(account_id)
            .bind(&input.table_name)
            .execute(&mut *tx)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        }

        // WarmThroughput on the table and on updated indexes: stored as sent,
        // nothing acts on it. Validated by the engine against the current values.
        Self::store_warm_throughput_updates(&mut tx, account_id, &table_id, &input).await?;
        store_index_throughput_updates(&mut tx, &table_id, &input).await?;

        // A vector index Create that projects attributes is checked against
        // the budget of 100 after the index checks below, which the service
        // answers first (measured 2026-12-17). The count starts from the
        // indexes the table has before this request changes them.
        let before_index_changes = if extenddb_core::validation::vector_projected_attribute_count(
            extenddb_core::validation::index_budget::created_vector_indexes(&input),
        ) > 0
        {
            Some(
                self.build_table_description_on(&mut tx, account_id, &input.table_name)
                    .await?,
            )
        } else {
            None
        };

        // Apply GSI updates (create/delete).
        // The WarmThroughput record each created GSI was inserted with, so the
        // restart before the response leaves a later Update's record alone.
        let mut created_warm: Vec<(String, serde_json::Value)> = Vec::new();
        let mut created_index_ids: Vec<String> = Vec::new();
        let mut deleted_index_ids: Vec<String> = Vec::new();
        // The merged and pruned attribute definitions persisted by this
        // UpdateTable, carried out of the catalog transaction so the post-commit
        // index DDL builds its columns from the same set the catalog now holds.
        let mut merged_attr_defs_for_ddl: Option<Vec<AttributeDefinition>> = None;
        if let Some(updates) = &input.global_secondary_index_updates {
            {
                // One index change at a time while a GSI builds, as the service
                // has it: a Create, or a Delete of any other GSI, is refused with
                // LimitExceededException (measured for both, in both of the
                // service's CREATING phases). A Delete of the index that is
                // building is a different case and is left to the delete path.
                // Read under the table row lock taken above, which every
                // UpdateTable takes, so two requests cannot both pass.
                refuse_while_building(&mut tx, &table_id, updates).await?;
            }
            for update in updates {
                if let Some(create) = &update.create {
                    // Across families, not just this one: see
                    // `ensure_index_name_free`.
                    ensure_index_name_free(&mut tx, &table_id, &create.index_name).await?;

                    let gsi_ks = to_catalog_json(&create.key_schema)?;
                    let gsi_proj = to_catalog_json(&create.projection)?;
                    let gsi_pt = create
                        .provisioned_throughput
                        .as_ref()
                        .map(serde_json::to_value)
                        .transpose()
                        .map_err(|e| StorageError::Internal(e.to_string()))?;

                    let gsi_warm = warm_throughput_record_for_create(
                        create.warm_throughput.as_ref(),
                        Self::control_plane_delay_secs(&mut tx).await?,
                    )
                    .as_ref()
                    .map(serde_json::to_value)
                    .transpose()
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                    let index_id = uuid::Uuid::new_v4().to_string();
                    sqlx::query(
                        r"INSERT INTO indexes
                           (table_id, index_name, index_id, index_type, key_schema, projection,
                            index_status, provisioned_throughput, warm_throughput)
                           VALUES ($1, $2, $3, 'GSI', $4, $5, 'CREATING', $6, $7)",
                    )
                    .bind(&table_id)
                    .bind(&create.index_name)
                    .bind(&index_id)
                    .bind(&gsi_ks)
                    .bind(&gsi_proj)
                    .bind(&gsi_pt)
                    .bind(&gsi_warm)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                    if let Some(warm) = gsi_warm {
                        created_warm.push((create.index_name.clone(), warm));
                    }
                    created_index_ids.push(index_id);
                    // The data table is created before this transaction commits, and
                    // the index is published CREATING; see the block before the
                    // commit and `data::gsi_build`.
                }

                if let Some(delete) = &update.delete {
                    // Verify the index exists and fetch its index_id.
                    let existing: Option<(String, String)> = sqlx::query_as(
                        "SELECT index_name, index_id FROM indexes WHERE table_id = $1 AND index_name = $2",
                    )
                    .bind(&table_id)
                    .bind(&delete.index_name)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;

                    let (_, del_index_id) = existing
                        .ok_or_else(|| StorageError::IndexNotFound(delete.index_name.clone()))?;

                    // Delete the index metadata.
                    sqlx::query("DELETE FROM indexes WHERE table_id = $1 AND index_name = $2")
                        .bind(&table_id)
                        .bind(&delete.index_name)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                    deleted_index_ids.push(del_index_id);

                    // Drop the index data table on the data pool after catalog commit.
                }
            }

            // Recompute attribute_definitions for the post-update table.
            //
            // The effective set is the stored definitions merged with the
            // request's, then pruned to the attributes still referenced by the
            // table key schema or by an index surviving this update. See
            // effective_attribute_definitions for the measured behaviour and the
            // reason merging alone is not enough (issue #259).
            //
            // This runs whether or not the request carried AttributeDefinitions,
            // because a GSI deletion prunes without the request naming anything.
            // The index rows were created and deleted above in this same
            // transaction, so `indexes` already holds exactly the surviving set;
            // the stored definitions were read under the FOR UPDATE lock, so the
            // read-modify-write is atomic against a concurrent UpdateTable.
            let stored_attr_defs: Vec<AttributeDefinition> = from_catalog_json(ad_json.clone())?;
            let table_key_schema: Vec<KeySchemaElement> = from_catalog_json(ks_json.clone())?;

            let surviving_rows: Vec<(serde_json::Value,)> =
                sqlx::query_as("SELECT key_schema FROM indexes WHERE table_id = $1")
                    .bind(&table_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
            let mut surviving_index_key_schemas: Vec<Vec<KeySchemaElement>> =
                Vec::with_capacity(surviving_rows.len());
            for (ks_value,) in surviving_rows {
                surviving_index_key_schemas.push(from_catalog_json(ks_value)?);
            }

            let effective = effective_attribute_definitions(
                &stored_attr_defs,
                input.attribute_definitions.as_deref().unwrap_or(&[]),
                &table_key_schema,
                &surviving_index_key_schemas,
            );

            if effective != stored_attr_defs {
                let effective_json = to_catalog_json(&effective)?;
                sqlx::query(
                    "UPDATE tables SET attribute_definitions = $1 \
                     WHERE account_id = $2 AND table_name = $3",
                )
                .bind(&effective_json)
                .bind(account_id)
                .bind(&input.table_name)
                .execute(&mut *tx)
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            }
            merged_attr_defs_for_ddl = Some(effective);
        }

        // Ids of the vector indexes this request deletes, so their data tables can
        // be dropped after the catalog commit, in the same order as the GSI drops.
        let mut deleted_vector_index_ids: Vec<String> = Vec::new();
        // Indexes this request creates, with their specifications, so the build can
        // start after the catalog commit.
        let mut created_vector_indexes: Vec<(
            String,
            extenddb_core::types::VectorIndexSpecification,
        )> = Vec::new();
        // Vector index create/delete.
        //
        // Both are implemented and both are reachable over the wire: this backend
        // declares vector search capability whenever pgvector is present, so the
        // engine's gate passes and a client can create or delete a vector index
        // here. Create records the catalog row in this transaction and starts the
        // build after the commit, which is why the created ids are collected
        // rather than acted on inline.
        //
        // A catalog row with no storage behind it would be an index that reports
        // ACTIVE and answers nothing, so the create path's failure story is to
        // leave the index CREATING for recovery rather than to publish it.
        // Wrapped so a failure anywhere in this block gives the holds back.
        //
        // With a separate data database, `take_hold` writes to a different database
        // from the catalog, so it commits on its own and the catalog rollback cannot
        // undo it; on one shared database it joins the catalog transaction and rolls
        // back with it. Any error between the first hold and the commit below would leave a hold
        // with no catalog row to release it, and a hold stops the propagation queue
        // claiming anything for that table: an ordinary 400, such as one create
        // paired with a delete of an index that does not exist, would silently freeze
        // that table's index propagation until a restart.
        let mut taken_holds: Vec<String> = Vec::new();
        let vector_updates: Result<(), StorageError> = async {
            if let Some(updates) = &input.vector_index_updates {
                // Per-table cap on the NET effect of the whole request, not per action,
                // so a delete paired with a create against a full table passes whatever
                // order they are listed in: the request is a set of changes rather than
                // a program. Deletes of absent indexes fail below anyway, so counting
                // every delete here cannot let an over-cap request through.
                //
                // UpdateTable reports this as LimitExceededException with different
                // wording from CreateTable's ValidationException. Counted inside the
                // transaction under the row lock, so a concurrent request cannot change
                // the answer between the count and the insert.
                let existing: i64 =
                    sqlx::query_scalar("SELECT COUNT(*) FROM vector_indexes WHERE table_id = $1")
                        .bind(&table_id)
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                let creates = i64::try_from(updates.iter().filter(|u| u.create.is_some()).count())
                    .unwrap_or(i64::MAX);
                let deletes =
                    i64::try_from(updates.iter().filter(|u| u.delete.is_some()).count()).unwrap_or(0);
                if existing + creates - deletes
                    > i64::try_from(extenddb_core::types::MAX_VECTOR_INDEXES_PER_TABLE)
                        .unwrap_or(i64::MAX)
                {
                    return Err(StorageError::LimitExceeded(
                        extenddb_core::types::VECTOR_INDEX_COUNT_LIMIT_UPDATE.to_owned(),
                    ));
                }

                for update in updates {
                    if let Some(create) = &update.create {
                        // The vector attribute cannot be a key attribute. CreateTable
                        // reports that through the conflicting-definition rule, because
                        // the key must be declared there; on UpdateTable the key is not
                        // re-declared, and the service instead reports a redefinition
                        // naming both shapes, with the vector as type L and its
                        // dimension count.
                        let base_key_schema: Vec<KeySchemaElement> =
                            from_catalog_json(ks_json.clone())?;
                        let stored_attr_defs: Vec<AttributeDefinition> =
                            from_catalog_json(ad_json.clone())?;
                        let vec_attr_name = &create.vector_attribute.attribute_name;
                        if let Some(ks) = base_key_schema
                            .iter()
                            .find(|ks| &ks.attribute_name == vec_attr_name)
                        {
                            let existing_type = stored_attr_defs
                                .iter()
                                .find(|ad| &ad.attribute_name == vec_attr_name)
                                .map_or("S", |ad| match ad.attribute_type {
                                    extenddb_core::types::ScalarAttributeType::S => "S",
                                    extenddb_core::types::ScalarAttributeType::N => "N",
                                    extenddb_core::types::ScalarAttributeType::B => "B",
                                });
                            let key_type = match ks.key_type {
                                extenddb_core::types::KeyType::Hash => "HASH",
                                extenddb_core::types::KeyType::Range => "RANGE",
                            };
                            return Err(StorageError::Validation(
                                extenddb_core::types::vector_attribute_redefines_key(
                                    vec_attr_name,
                                    existing_type,
                                    key_type,
                                    create.dimensions,
                                ),
                            ));
                        }

                        ensure_index_name_free(&mut tx, &table_id, &create.index_name).await?;

                        let index_id = uuid::Uuid::new_v4().to_string();
                        let vec_attr = to_catalog_json(&create.vector_attribute)?;
                        let search_schema = create
                            .search_schema_for_storage()
                            .map(to_catalog_json)
                            .transpose()?;
                        let projection = to_catalog_json(&create.projection)?;
                        let distance = extenddb_storage::vector_catalog::distance_function_token(
                            create.distance_function,
                        )?;

                        // The hold goes in BEFORE the CREATING row commits, so there is
                        // no instant where a writer can enqueue against an index the
                        // propagation queue does not yet know to hold back.
                        // On one shared database the hold joins the catalog transaction,
                        // which holds a connection already and commits it with the row.
                        if self.shared_data_pool {
                            crate::data::vector_index::take_hold(&mut *tx, &table_id, &index_id)
                                .await?;
                        } else {
                            crate::data::vector_index::take_hold(
                                &self.data_pool,
                                &table_id,
                                &index_id,
                            )
                            .await?;
                        }
                        taken_holds.push(index_id.clone());

                        // `backfilling` starts false rather than absent or true: the
                        // member appears as false while the index exists and its scan
                        // has not started, flips to true during, and is removed once
                        // ACTIVE.
                        sqlx::query(
                            r"INSERT INTO vector_indexes
                               (table_id, index_name, index_id, dimensions, distance_function,
                                vector_attribute, search_schema, projection, index_status, backfilling)
                               VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'CREATING', false)",
                        )
                        .bind(&table_id)
                        .bind(&create.index_name)
                        .bind(&index_id)
                        .bind(i32::try_from(create.dimensions).map_err(|_| {
                            StorageError::Internal(format!(
                                "vector dimensions out of range: {}",
                                create.dimensions
                            ))
                        })?)
                        .bind(&distance)
                        .bind(&vec_attr)
                        .bind(&search_schema)
                        .bind(&projection)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                        created_vector_indexes.push((index_id, create.clone()));
                        continue;
                    }
                    if let Some(delete) = &update.delete {
                        let existing: Option<(String, String, Option<bool>)> = sqlx::query_as(
                            "SELECT index_id, index_status, backfilling FROM vector_indexes \
                             WHERE table_id = $1 AND index_name = $2",
                        )
                        .bind(&table_id)
                        .bind(&delete.index_name)
                        .fetch_optional(&mut *tx)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;

                        let (del_index_id, index_status, backfilling) = existing
                            .ok_or_else(|| StorageError::IndexNotFound(delete.index_name.clone()))?;

                        // Deleting an index that is still being created is
                        // phase-dependent, and the discriminator is the same
                        // `backfilling` flag the wire reports. While the index is
                        // allocating resources the service refuses the delete and
                        // asks the caller to retry; once the backfill is running it
                        // accepts. Measured against the service on 2026-08-19.
                        if index_status == "CREATING" && backfilling == Some(false) {
                            return Err(StorageError::IndexesInUse(
                                extenddb_core::types::vector_index_delete_in_allocation_phase(
                                    &input.table_name,
                                    &delete.index_name,
                                ),
                            ));
                        }

                        // Deleted synchronously: this backend has no observable
                        // DELETING window, because the catalog row and the storage go
                        // away together. The divergence from the service, which
                        // leaves the index in DELETING long enough to observe, is a
                        // documented one.
                        sqlx::query(
                            "DELETE FROM vector_indexes WHERE table_id = $1 AND index_name = $2",
                        )
                        .bind(&table_id)
                        .bind(&delete.index_name)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| StorageError::Internal(e.to_string()))?;
                        deleted_vector_index_ids.push(del_index_id);
                    }
                }
            }
            if let Some(before) = &before_index_changes {
                extenddb_core::validation::validate_projected_attribute_total(
                    extenddb_core::validation::index_budget::projected_after_index_updates(
                        before, &input,
                    ),
                )
                .map_err(|e| StorageError::Validation(e.message().to_owned()))?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = vector_updates {
            // On one shared database the holds are in the catalog transaction and
            // roll back with it; a release here would wait for a second connection.
            if !self.shared_data_pool {
                release_taken_holds(&self.data_pool, &table_id, &taken_holds, &input.table_name)
                    .await;
            }
            return Err(e);
        }

        // New GSIs get their data table BEFORE the catalog row commits. Every write
        // reads the catalog fresh, so from the commit on, a write maintains this
        // index; with the table created afterwards, writes in between failed on the
        // missing table or queued rows the worker then dropped.
        //
        // Build ownership is taken here too, before the row is visible, so a peer's
        // recovery sweep never sees a CREATING row with nobody holding it. It is an
        // efficiency measure only: a second, concurrent build is correct, because a
        // full backfill pass is enough on its own to publish the index.
        //
        // That is for a build that gets one of the engine's build slots
        // (`GSI_BUILD_SLOTS`) here; the request takes one only if it is free, and
        // never waits. A build that gets none waits for a slot in its task and
        // takes ownership then, so that while it waits it holds no PostgreSQL
        // session. Until then its CREATING row has no owner, and a recovery sweep
        // may take the index and build it instead.
        let base_key_schema: Vec<KeySchemaElement> = from_catalog_json(ks_json.clone())?;
        let base_attr_defs: Vec<AttributeDefinition> = from_catalog_json(ad_json.clone())?;
        // Built from the merged and pruned set rather than the request's subset: a
        // new index may key on an attribute the base table already defined, and on
        // a conflicting redeclaration the stored type is the one that counts.
        let effective_attr_defs: Vec<AttributeDefinition> = merged_attr_defs_for_ddl
            .clone()
            .unwrap_or_else(|| base_attr_defs.clone());
        let mut gsi_builds: Vec<GsiBuild> = Vec::new();
        let build_slot = if created_index_ids.is_empty() {
            None
        } else {
            std::sync::Arc::clone(&self.gsi_build_slots)
                .try_acquire_owned()
                .ok()
        };
        if let Some(updates) = &input.global_secondary_index_updates {
            let creates = updates.iter().filter_map(|u| u.create.as_ref());
            for (create, index_id) in creates.zip(&created_index_ids) {
                let owner = match &build_slot {
                    Some(_) => {
                        crate::data::vector_index::build_ownership(&self.data_pool, index_id).await
                    }
                    None => None,
                };
                if owner.is_none() && build_slot.is_some() {
                    // The build goes ahead without it: a second build of the same index
                    // by the recovery worker is harmless to the index's contents, and
                    // removal of a failed build is conditional on the row still being
                    // CREATING, so a published index cannot be taken away.
                    tracing::warn!(
                        "could not take build ownership for GSI '{}' on '{}'; the recovery \
                         worker may build it a second time",
                        create.index_name,
                        input.table_name,
                    );
                }
                let made = if self.shared_data_pool {
                    // One database: the table is created in the catalog transaction,
                    // which holds a connection already, and commits with the row.
                    Self::create_index_data_table(
                        &mut tx,
                        index_id,
                        &create.key_schema,
                        &effective_attr_defs,
                        &base_key_schema,
                        &base_attr_defs,
                    )
                    .await
                } else {
                    async {
                        let mut data_tx = self
                            .data_pool
                            .begin()
                            .await
                            .map_err(|e| StorageError::Internal(e.to_string()))?;
                        Self::create_index_data_table(
                            &mut data_tx,
                            index_id,
                            &create.key_schema,
                            &effective_attr_defs,
                            &base_key_schema,
                            &base_attr_defs,
                        )
                        .await?;
                        data_tx
                            .commit()
                            .await
                            .map_err(|e| StorageError::Internal(e.to_string()))
                    }
                    .await
                };
                if let Err(e) = made {
                    tracing::error!(
                        "Failed to create data table for GSI '{}' on '{}': {e}",
                        create.index_name,
                        input.table_name,
                    );
                    // On one shared database the tables and holds roll back with the
                    // catalog transaction; cleaning up here would wait for a second
                    // connection.
                    if !self.shared_data_pool {
                        drop_gsi_tables(&self.data_pool, &gsi_builds).await;
                        release_taken_holds(
                            &self.data_pool,
                            &table_id,
                            &taken_holds,
                            &input.table_name,
                        )
                        .await;
                    }
                    return Err(e);
                }
                gsi_builds.push(GsiBuild {
                    index_name: create.index_name.clone(),
                    def: crate::gsi_queue::GsiIndexDef {
                        index_id: index_id.clone(),
                        key_schema: create.key_schema.clone(),
                        projection: create.projection.clone(),
                    },
                    _owner: owner,
                });
            }
        }

        // The commit is inside the same recovery, because it is the one remaining path
        // that can fail after a hold has been taken. A failing commit is also the
        // moment the infrastructure is already unhappy, which is the worst time to
        // leave a table's index propagation paused for a request the client already
        // knows failed.
        if let Err(e) = tx
            .commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))
        {
            // A commit can fail on the way back after it took effect. Drop a new
            // GSI's data table only if its catalog row really is absent: a CREATING
            // row with no table would fail every synchronous write to the table
            // until recovery re-created it.
            // On one shared database the tables and holds were in the transaction
            // that just failed to commit, so they are as present as the row is.
            let mut uncommitted = Vec::new();
            for b in gsi_builds.into_iter().filter(|_| !self.shared_data_pool) {
                let present: Option<(i32,)> =
                    sqlx::query_as("SELECT 1 FROM indexes WHERE table_id = $1 AND index_id = $2")
                        .bind(&table_id)
                        .bind(&b.def.index_id)
                        .fetch_optional(&self.pool)
                        .await
                        .unwrap_or(Some((1,)));
                if present.is_none() {
                    uncommitted.push(b);
                }
            }
            drop_gsi_tables(&self.data_pool, &uncommitted).await;
            if !self.shared_data_pool {
                release_taken_holds(&self.data_pool, &table_id, &taken_holds, &input.table_name)
                    .await;
            }
            return Err(e);
        }

        if let Some(pending) = pending_stream {
            pending.apply(self, account_id, &input.table_name).await?;
        }

        // Drop the data tables of deleted GSIs, after the catalog commit.
        if let Some(updates) = &input.global_secondary_index_updates {
            let mut delete_idx = 0usize;
            for update in updates {
                if update.delete.is_some() {
                    let idx_id = &deleted_index_ids[delete_idx];
                    delete_idx += 1;
                    let idx_table = Self::index_table_name_static(idx_id);
                    if let Err(e) = sqlx::query(sqlx::AssertSqlSafe(format!(
                        "DROP TABLE IF EXISTS {idx_table}"
                    )))
                    .execute(&self.data_pool)
                    .await
                    {
                        tracing::warn!(
                            "Failed to drop data table for deleted GSI on '{}': {e}",
                            input.table_name,
                        );
                    }
                }
            }
        }

        // Vector index builds start after the catalog commit, so a crash in between
        // leaves a CREATING row for the reconciler rather than an ACTIVE index over
        // a table that was never populated.
        for (index_id, create) in &created_vector_indexes {
            let base_key_schema: Vec<KeySchemaElement> = from_catalog_json(ks_json.clone())?;
            let base_attr_defs: Vec<AttributeDefinition> = from_catalog_json(ad_json.clone())?;

            let started = self
                .start_vector_index_build(
                    &table_id,
                    index_id,
                    create,
                    base_key_schema,
                    base_attr_defs,
                )
                .await;
            if let Err(e) = started {
                // Setting up the build failed, so nothing will ever publish this
                // index. Roll the whole thing back rather than leaving a CREATING
                // row that a reconciler would keep retrying: the request failed, and
                // the client will see that.
                tracing::error!(
                    "Failed to start the build for vector index '{}' on '{}', cleaning up: {e}",
                    create.index_name,
                    input.table_name,
                );
                let _ = sqlx::query(
                    "DELETE FROM vector_indexes WHERE table_id = $1 AND index_name = $2",
                )
                .bind(&table_id)
                .bind(&create.index_name)
                .execute(&self.pool)
                .await;
                let _ =
                    crate::data::vector_index::release_hold(&self.data_pool, &table_id, index_id)
                        .await;
                let mut data_tx = self
                    .data_pool
                    .begin()
                    .await
                    .map_err(|e| StorageError::Internal(e.to_string()))?;
                let _ = Self::drop_vector_data_table(&mut data_tx, index_id).await;
                let _ = data_tx.commit().await;
                return Err(e);
            }
        }

        // Vector data tables are dropped after the catalog commit, like the GSI
        // ones: the catalog is the record of what exists, so it commits first and
        // a crash in between leaves an unreferenced table rather than an index
        // whose rows are gone.
        for index_id in &deleted_vector_index_ids {
            // The hold goes with the index. A build in progress will fail on its
            // next batch because the data table is gone, and a failed build
            // deliberately leaves its index CREATING for recovery, so nothing else
            // would ever release this. Left behind it stops the propagation queue
            // claiming ANY row for this table, permanently: one index deleted
            // mid-build would freeze every later write on the table.
            if let Err(e) =
                crate::data::vector_index::release_hold(&self.data_pool, &table_id, index_id).await
            {
                tracing::warn!(
                    "Failed to release the queue hold for a deleted vector index on '{}': {e}",
                    input.table_name,
                );
            }
            let mut data_tx = self
                .data_pool
                .begin()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))?;
            if let Err(e) = Self::drop_vector_data_table(&mut data_tx, index_id).await {
                tracing::warn!(
                    "Failed to drop the data table for a deleted vector index on '{}': {e}",
                    input.table_name,
                );
                continue;
            }
            // The queue rows for this index outlive it, deliberately. The worker
            // consumes them when it finds the data table gone, which is the route
            // that keeps a partition moving; deleting them here would need the same
            // transaction as the catalog change to be safe, and it is not.
            if let Err(e) = data_tx
                .commit()
                .await
                .map_err(|e| StorageError::Internal(e.to_string()))
            {
                tracing::warn!(
                    "Failed to commit the vector data table drop on '{}': {e}",
                    input.table_name,
                );
            }
        }

        // Fill and publish the new GSIs, last, so a failed build cannot skip the
        // rest of this request's post-commit work above. See `data::gsi_build` for
        // why the wait and the barrier make the backfill see every write that did
        // not see the index.
        //
        // The build runs in a task of its own and the request returns without
        // waiting for it, which is what the service does: UpdateTable answers at
        // once with the index `CREATING`, the backfill runs in the background, and
        // DescribeTable reports `ACTIVE` when it has finished. Measured on
        // 2026-10-30 with 2,000 items: the response came back in under 100 ms with
        // `IndexStatus: CREATING`, and the index turned `ACTIVE` minutes later.
        // Awaiting the build here made the response wait for every existing item
        // to be indexed, which exceeded the SDKs' default read timeout on a
        // 20,000-item table (#654).
        //
        // Detached rather than awaited also means a client that disconnects cannot
        // cancel the build halfway: that would leave the barrier's lock request or
        // a page's row locks to be released whenever the pooled connection is next
        // used.
        //
        // What the task leaves behind on failure. A build that fails for a passing
        // reason (a conflict, a timeout, a lost connection) leaves its index
        // CREATING, with its data table, and ends; the ownership lock goes with the
        // task, and the recovery worker (`gsi_build::recovery_worker`) rebuilds the
        // index on its next pass, as it does after a server restart. One that would
        // fail the same way every time is removed, as the recovery worker removes
        // one, so that an index never sits CREATING forever refusing every other
        // index change on the table; the failure is logged at error level, and the
        // caller sees the index gone from DescribeTable and can issue the Create
        // again. The service never reports a failed backfill, so there is no
        // measured state to copy here.
        if !gsi_builds.is_empty() {
            let catalog = self.pool.clone();
            let data = self.data_pool.clone();
            let slots = std::sync::Arc::clone(&self.gsi_build_slots);
            let build_table_id = table_id.clone();
            let table_name = input.table_name.clone();
            let base_ks = base_key_schema.clone();
            let attr_defs = effective_attr_defs.clone();
            tokio::spawn(async move {
                // Held until the task ends, whichever way it ends.
                let _slot = match build_slot {
                    Some(slot) => slot,
                    None => {
                        // No slot was free when the request ran: wait for one, then
                        // take ownership. An index someone else owns by then (a
                        // recovery sweep, here or on a peer) is theirs to build, and
                        // so is one whose ownership session cannot be opened, which
                        // the recovery sweep retries.
                        let Ok(slot) = slots.acquire_owned().await else {
                            // Only a closed semaphore refuses, and this one is
                            // never closed.
                            return;
                        };
                        for mut b in std::mem::take(&mut gsi_builds) {
                            b._owner =
                                crate::data::vector_index::build_ownership(&data, &b.def.index_id)
                                    .await;
                            if b._owner.is_none() {
                                continue;
                            }
                            // Re-read under ownership, as the recovery sweep does
                            // after its own wait. The index had no owner while this
                            // task waited, so a sweep may have built, published and
                            // let go of it by now, or the index may have been
                            // deleted. A second build would scan the whole table
                            // again behind a write barrier for nothing.
                            match index_still_building(&catalog, &b.def.index_id).await {
                                Ok(true) => gsi_builds.push(b),
                                Ok(false) => {}
                                Err(e) => tracing::warn!(
                                    index_id = %b.def.index_id,
                                    "could not re-check a CREATING GSI; leaving it to the \
                                     recovery worker: {e}"
                                ),
                            }
                        }
                        if gsi_builds.is_empty() {
                            return;
                        }
                        slot
                    }
                };
                let built = build_gsis(
                    &catalog,
                    &data,
                    &build_table_id,
                    &base_ks,
                    &attr_defs,
                    &gsi_builds,
                )
                .await;
                let Err((first_failed, e)) = built else {
                    return;
                };
                let unfinished = &gsi_builds[first_failed..];
                if is_transient(&e) {
                    for b in unfinished {
                        tracing::warn!(
                            "Could not finish building GSI '{}' on '{table_name}'; it stays \
                             CREATING for the recovery worker to finish: {e}",
                            b.index_name,
                        );
                    }
                    return;
                }
                // A failure that would recur on every attempt: remove the index. The
                // engine allows one index action per UpdateTable, so `unfinished` is
                // the one build in practice; the loop is for the shape of the data,
                // not for a second index.
                for b in unfinished {
                    tracing::error!(
                        "Failed to build GSI '{}' on '{table_name}', removing it: {e}",
                        b.index_name,
                    );
                    remove_failed_build(&catalog, &data, &build_table_id, b).await;
                }
            });
        }

        // A new GSI's WarmThroughput UPDATING window starts at its insert, inside
        // the catalog transaction. The work above, including the index's data
        // table, the commit and the spawn of the build task, comes between the
        // insert and the response. Start the window again here so the response
        // reports it UPDATING, as the service does.
        self.restart_created_gsi_warm_throughput(&table_id, &created_warm)
            .await?;

        let mut desc = self
            .build_table_description(account_id, &input.table_name)
            .await?;
        answer_status(&mut desc, opens_window);
        Ok(desc)
    }

    /// Create a vector index's data table and start its backfill.
    ///
    /// Ownership is taken here rather than being a shared-lifecycle primitive,
    /// which is what the lifecycle contract asks of a multi-process backend: the
    /// token is acquired before the driver is spawned and released when the task
    /// ends. A session-scoped advisory lock is the right token because it dies
    /// with the connection, so a crashed front-end's claim disappears on its own
    /// rather than needing a timeout to be disbelieved. The heartbeat column is
    /// what a peer reads to tell a slow build from a dead one without taking the
    /// lock.
    async fn start_vector_index_build(
        &self,
        table_id: &str,
        index_id: &str,
        create: &extenddb_core::types::VectorIndexSpecification,
        base_key_schema: Vec<KeySchemaElement>,
        base_attr_defs: Vec<AttributeDefinition>,
    ) -> Result<(), StorageError> {
        let mut data_tx = self
            .data_pool
            .begin()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        Self::create_vector_data_table(
            &mut data_tx,
            index_id,
            create.dimensions,
            &base_key_schema,
            &base_attr_defs,
        )
        .await?;
        data_tx
            .commit()
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

        let mut ops = crate::data::vector_index::PostgresVectorBuild {
            catalog: self.pool.clone(),
            data: self.data_pool.clone(),
            queue_notify: self.gsi_queue.clone(),
            table_id: table_id.to_owned(),
            index_id: index_id.to_owned(),
            base_key_schema,
            attribute_definitions: base_attr_defs,
            dimensions: create.dimensions,
            meta: None,
        };
        ops.load_meta().await?;

        let index_name = create.index_name.clone();
        let batch_delay =
            std::time::Duration::from_millis(self.vector_backfill_batch_delay().await);
        // How long the index stays in the resource-allocation phase before the
        // flip below, inside the detached task this call spawns.
        let allocation_delay = self.vector_allocation_phase_delay().await;
        // The floor on how long the index reports `Backfilling: true` before it
        // is ACTIVE, counted from the flip to backfilling below, so the second
        // phase is observable however long the first one lasts. The wait itself
        // lives in the shared driver, beside the flip it delays; the SQLite
        // backend applies the same floor.
        let min_creating =
            std::time::Duration::from_millis(self.vector_index_min_creating_ms().await);
        let ownership_pool = self.data_pool.clone();
        let ownership_id = index_id.to_owned();
        let hold_table_id = table_id.to_owned();
        tokio::spawn(async move {
            // Held for the life of the build and dropped with the task, which is
            // what makes a dead builder's claim vanish. A peer that finds the lock
            // free and the heartbeat stale may rebuild.
            let Some(_owner) =
                crate::data::vector_index::build_ownership(&ownership_pool, &ownership_id).await
            else {
                // Someone else owns it, so leave the hold to them: releasing it here
                // would let writes reach an index whose backfill is still running.
                tracing::info!(
                    index_name = %index_name,
                    "another process already owns this vector index build; leaving it to that one"
                );
                return;
            };
            // The resource-allocation phase, `Backfilling: false`. Nothing waits when
            // the delay is zero, which is the same shape the shared driver uses for
            // its own inter-batch pause.
            if !allocation_delay.is_zero() {
                tokio::time::sleep(allocation_delay).await;
            }
            // Outside the backfill transaction, deliberately: the flag exists to be
            // readable while the scan runs, so setting it inside would make it
            // invisible to every observer. Inside the task rather than before the
            // spawn, so the caller returns while the index is still allocating,
            // which is the state the service reports first.
            if let Err(e) =
                extenddb_storage::vector_lifecycle::VectorIndexBuild::set_backfilling(&mut ops)
                    .await
            {
                // Give up the hold on the way out, or this index becomes undeletable
                // on a table that has stopped propagating: the delete path refuses a
                // CREATING index reporting `Backfilling: false` and tells the caller
                // to retry during backfilling, which is exactly the phase that just
                // failed to arrive. The only other exit would be a restart.
                //
                // Safe because recovery rebuilds rather than resumes:
                // `reset_data_table` drops the data table first, so any queue rows
                // applied in the meantime are discarded rather than colliding with
                // the backfill's deliberately plain INSERT. This turns a wedge into
                // the ordinary crashed-build state the reconciler already repairs.
                if let Err(release) = crate::data::vector_index::release_hold(
                    &ownership_pool,
                    &hold_table_id,
                    &ownership_id,
                )
                .await
                {
                    tracing::error!(
                        index_name = %index_name,
                        "could not release the build hold for an abandoned build; the table's \
                         index propagation stays paused until startup reconciliation: {release}"
                    );
                }
                tracing::error!(
                    index_name = %index_name,
                    "could not mark the vector index as backfilling, leaving it CREATING \
                     for startup reconciliation: {e}"
                );
                return;
            }
            extenddb_storage::vector_lifecycle::complete_build(
                ops,
                &index_name,
                extenddb_storage::vector_lifecycle::BACKFILL_BATCH,
                batch_delay,
                Some(tokio::time::Instant::now() + min_creating),
            )
            .await;
        });
        Ok(())
    }
}
