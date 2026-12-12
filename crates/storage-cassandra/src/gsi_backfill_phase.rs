// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The start of a GSI backfill, as the catalog records it.
//!
//! DescribeTable reports `Backfilling` for a `CREATING` GSI as whether its row
//! carries a `backfill_heartbeat`, and a Query or Scan naming it is refused by
//! the same test (see `extenddb_storage::gsi_backfill`). `UpdateTable` inserts
//! the row with no heartbeat. The recovery worker writes one with its claim
//! when it takes the index up, before it rebuilds the data table and starts
//! the backfill, and the backfill refreshes it after every page. Written
//! before the backfill task starts, it also tells a later scan of the recovery
//! worker that the index is taken, so the scan does not rebuild it a second
//! time.

use std::time::Duration;

use cdrs_tokio::types::IntoRustByName as _;
use extenddb_storage::error::StorageError;

use crate::engine::CassandraEngine;

/// The `gsi_creating_phase_delay_ms` test hold for one table; zero when unset.
///
/// The recovery worker waits it before its claim, so the index stays in its
/// first phase, and the backfill task waits it again before its first page.
/// The worker is one loop, so the first wait also delays the indexes queued
/// behind this one.
pub(crate) async fn creating_phase_delay(engine: &CassandraEngine, table_name: &str) -> Duration {
    let catalog_ks = engine.catalog_keyspace();
    let key = extenddb_core::settings_keys::gsi_creating_phase_delay_key(table_name);
    let row = crate::cassandra_util::query_optional::<StorageError>(
        &engine.session_arc(),
        &format!("SELECT value FROM {catalog_ks}.settings WHERE key = ?"),
        cdrs_tokio::query_values!(key.as_str()),
        "gsi_creating_phase_delay",
    )
    .await
    .ok()
    .flatten();
    let value: Option<String> = row.and_then(|r| r.get_by_name("value").ok().flatten());
    extenddb_storage::gsi_backfill::phase_delay(value.as_deref())
}
