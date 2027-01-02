// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Test hook: hold the next `DescribeTable` of a named table on one engine
//! between its read of the table row and its read of the index rows, so a
//! test can commit a write in that window. Compiled only with `test-hooks`.

use std::sync::{Arc, Mutex, PoisonError};

use extenddb_storage::test_pause::{Pause, PausePoint};

use crate::store::SqliteEngine;

/// The table whose next description the armed pause holds. The pause is
/// keyed by the engine as well, because the crate's other tests describe
/// their own tables concurrently, some under the same name on another
/// engine.
static TABLE: Mutex<Option<String>> = Mutex::new(None);
static PAUSE: PausePoint<usize> = PausePoint::new();

/// The engine's key for the pause: the address of its write lock, which the
/// engine's clones share.
fn engine_key(engine: &SqliteEngine) -> usize {
    Arc::as_ptr(&engine.write_lock).addr()
}

/// Arm a pause for the next description of `table_name` on `engine`.
/// Dropping the handle disarms it and releases a description held at it.
/// Only the crate's own tests arm it.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn arm(engine: &SqliteEngine, table_name: &str) -> Pause<usize> {
    *TABLE.lock().unwrap_or_else(PoisonError::into_inner) = Some(table_name.to_owned());
    PAUSE.arm(engine_key(engine))
}

pub(crate) async fn reached(engine: &SqliteEngine, table_name: &str) {
    let armed = TABLE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_deref()
        == Some(table_name);
    if armed {
        PAUSE.reached(engine_key(engine)).await;
    }
}
