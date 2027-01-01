// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog consistency checks of `extenddb catalog-check` that read the
//! catalog rows alone: index rows without a table row, and tables stuck in a
//! transitional status.

use extenddb_storage::diagnostics::{DiagError, DiagResult, StuckTable};
use sqlx::PgPool;

/// The names of the `indexes` rows whose `table_id` no `tables` row has.
pub(super) async fn orphaned_index_entries(catalog: &PgPool) -> DiagResult<Vec<String>> {
    let rows: Vec<(String,)> = sqlx::query_as(
        "SELECT i.index_name FROM indexes i \
         LEFT JOIN tables t ON i.table_id = t.table_id \
         WHERE t.table_id IS NULL",
    )
    .fetch_all(catalog)
    .await
    .map_err(|e| DiagError::QueryFailed(e.to_string()))?;
    Ok(rows.into_iter().map(|(name,)| name).collect())
}

/// The `tables` rows in `CREATING` or `DELETING` whose status changed more
/// than 10 minutes ago.
pub(super) async fn stuck_transitions(catalog: &PgPool) -> DiagResult<Vec<StuckTable>> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT table_name, table_status FROM tables \
         WHERE table_status IN ('CREATING', 'DELETING') \
         AND status_transition_at < NOW() - INTERVAL '10 minutes'",
    )
    .fetch_all(catalog)
    .await
    .map_err(|e| DiagError::QueryFailed(e.to_string()))?;
    Ok(rows
        .into_iter()
        .map(|(table_name, status)| StuckTable { table_name, status })
        .collect())
}
