// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hooks of a GSI Create:
//!
//! * a pause in an UpdateTable of an account that creates a GSI, after it
//!   created the GSI data tables and before it reads the table it describes,
//!   so a test can delete the table, or delete it and create it again, in
//!   that gap;
//! * a pause in a GSI backfill recovery pass over an index of a table, after
//!   it dropped the index data table and before its heartbeat, so a test can
//!   remove the index row in that gap.

#[cfg(feature = "test-hooks")]
use std::collections::HashMap;
#[cfg(feature = "test-hooks")]
use std::sync::{Arc, Mutex, OnceLock};

#[cfg(feature = "test-hooks")]
#[derive(Default)]
struct Armed {
    before_check: HashMap<String, Arc<super::Pause>>,
    recovery_before_heartbeat: HashMap<String, Arc<super::Pause>>,
}

#[cfg(feature = "test-hooks")]
fn with_armed<R>(f: impl FnOnce(&mut Armed) -> R) -> R {
    static ARMED: OnceLock<Mutex<Armed>> = OnceLock::new();
    let mut armed = ARMED
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    f(&mut armed)
}

/// Arm a pause in the next UpdateTable of `account_id` that creates a GSI,
/// after it created the GSI data tables and before it reads the table it
/// describes. Taken once.
#[cfg(feature = "test-hooks")]
pub fn pause_before_gsi_create_check(account_id: &str) -> Arc<super::Pause> {
    let pause = Arc::new(super::Pause::new());
    with_armed(|armed| {
        armed
            .before_check
            .insert(account_id.to_owned(), Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed [`pause_before_gsi_create_check`] for
/// `account_id`.
pub(crate) async fn before_gsi_create_check(account_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = with_armed(|armed| armed.before_check.remove(account_id)) {
        pause.hold().await;
    }
    let _ = account_id;
}

/// Arm a pause in the next GSI backfill recovery pass over an index of the
/// table `table_id`, after it dropped the index data table and before its
/// heartbeat. Taken once.
#[cfg(feature = "test-hooks")]
pub fn pause_recovery_before_heartbeat(table_id: &str) -> Arc<super::Pause> {
    let pause = Arc::new(super::Pause::new());
    with_armed(|armed| {
        armed
            .recovery_before_heartbeat
            .insert(table_id.to_owned(), Arc::clone(&pause));
    });
    pause
}

/// Hold here if a test armed [`pause_recovery_before_heartbeat`] for
/// `table_id`.
pub(crate) async fn recovery_before_heartbeat(table_id: &str) {
    #[cfg(feature = "test-hooks")]
    if let Some(pause) = with_armed(|armed| armed.recovery_before_heartbeat.remove(table_id)) {
        pause.hold().await;
    }
    let _ = table_id;
}
