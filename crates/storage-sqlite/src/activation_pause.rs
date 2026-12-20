// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Test hook: hold the control-plane pass inside the transaction that
//! activates the due tables, after its writes and before its commit, when it
//! activates a named table. The hook first reads the description of that table
//! on the transaction's connection, so a test can compare what the commit will
//! publish with what a `DescribeTable` reads at that point. Compiled only with
//! `test-hooks`.

use std::sync::{Mutex, PoisonError};

use extenddb_core::types::TableDescription;
use extenddb_storage::test_pause::{Pause, PausePoint};

use crate::store::SqliteEngine;

/// The account and the table whose activation the armed pause holds. Keyed by
/// name because the crate's other tests run passes on their own engines
/// concurrently.
static TABLE: Mutex<Option<(String, String)>> = Mutex::new(None);
/// The description the held pass read on its transaction's connection.
static READ: Mutex<Option<TableDescription>> = Mutex::new(None);
static PAUSE: PausePoint<()> = PausePoint::new();

/// Arm a pause for the next pass in this process that activates
/// `table_name`. Dropping the handle disarms it and releases a pass held at
/// it. Only the crate's own tests arm it.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn arm(account_id: &str, table_name: &str) -> Pause<()> {
    *TABLE.lock().unwrap_or_else(PoisonError::into_inner) =
        Some((account_id.to_owned(), table_name.to_owned()));
    PAUSE.arm(())
}

/// The description of the armed table that the held pass read on its
/// transaction's connection.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn read_in_transaction() -> Option<TableDescription> {
    READ.lock().unwrap_or_else(PoisonError::into_inner).take()
}

pub(crate) async fn reached(
    engine: &SqliteEngine,
    conn: &mut sqlx::SqliteConnection,
    activated: &[(String,)],
) {
    let armed = TABLE.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let Some((account_id, table_name)) = armed else {
        return;
    };
    if !activated.iter().any(|(name,)| *name == table_name) {
        return;
    }
    let read = engine
        .build_table_description_on(conn, &account_id, &table_name)
        .await
        .ok();
    *READ.lock().unwrap_or_else(PoisonError::into_inner) = read;
    PAUSE.reached(()).await;
}
