// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Test hook: hold the next `DescribeTable` of a named table between its read
//! of the table row and its read of the index rows, so a test can commit a
//! write in that window. Compiled only with `test-hooks`.

use std::sync::{Mutex, PoisonError};

use extenddb_storage::test_pause::{Pause, PausePoint};

/// The table whose next description the armed pause holds. Keyed by name
/// because the crate's other tests describe their own tables concurrently.
static TABLE: Mutex<Option<String>> = Mutex::new(None);
static PAUSE: PausePoint<()> = PausePoint::new();

/// Arm a pause for the next description of `table_name` in this process.
/// Dropping the handle disarms it and releases a description held at it.
/// Only the crate's own tests arm it.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn arm(table_name: &str) -> Pause<()> {
    *TABLE.lock().unwrap_or_else(PoisonError::into_inner) = Some(table_name.to_owned());
    PAUSE.arm(())
}

pub(crate) async fn reached(table_name: &str) {
    let armed = TABLE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_deref()
        == Some(table_name);
    if armed {
        PAUSE.reached(()).await;
    }
}
